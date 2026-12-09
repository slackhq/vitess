/*
Copyright 2024 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package smartconnpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/list"
	"vitess.io/vitess/go/race"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

type fakeWaitlistStatsExporter struct {
	exporterName string
	metricName   string
	gauge        *stats.GaugesFuncWithMultiLabels
	creates      int
}

func (e *fakeWaitlistStatsExporter) Name() string {
	return e.exporterName
}

func (e *fakeWaitlistStatsExporter) NewGaugesFuncWithMultiLabels(name, help string, labels []string, sample func() map[string]int64) *stats.GaugesFuncWithMultiLabels {
	e.creates++
	if e.creates > 1 {
		panic("duplicate metric registration")
	}
	e.metricName = name
	e.gauge = stats.NewGaugesFuncWithMultiLabels("", help, labels, sample)
	e.gauge.Counts()
	return e.gauge
}

func (e *fakeWaitlistStatsExporter) NewCounterFunc(string, string, func() int64) *stats.CounterFunc {
	return nil
}

func (e *fakeWaitlistStatsExporter) NewCountersWithMultiLabels(_ string, help string, labels []string) *stats.CountersWithMultiLabels {
	return stats.NewCountersWithMultiLabels("", help, labels)
}

func (e *fakeWaitlistStatsExporter) NewHistogram(_ string, help string, cutoffs []int64) *stats.Histogram {
	return stats.NewHistogram("", help, cutoffs)
}

type testPoolConfig struct {
	minDropDelay time.Duration
}

func (c testPoolConfig) LoadshedConfig(string) loadshed.SnakeConfig {
	minDropDelay := c.minDropDelay
	if minDropDelay == 0 {
		minDropDelay = time.Millisecond
	}
	return loadshed.SnakeConfig{
		Mode: func() loadshed.Mode { return loadshed.ModeEnabled },
		CoDel: loadshed.CoDelConfig{
			IntervalNs:        func() int64 { return time.Millisecond.Nanoseconds() },
			InitialIntervalNs: func() int64 { return time.Millisecond.Nanoseconds() },
			TargetNs:          func() int64 { return time.Millisecond.Nanoseconds() },
			InitialTargetNs:   func() int64 { return time.Millisecond.Nanoseconds() },
			Exponent:          func() float64 { return 1 },
			MinDropDelayNs:    func() int64 { return minDropDelay.Nanoseconds() },
		},
	}
}

// defaultTimingPoolConfig runs Snake enabled with the tablet's default CoDel
// timing: a 5ms target, an interval ratio of 20 (100ms interval) and a 100ms
// minimum drop delay.
type defaultTimingPoolConfig struct{}

func (defaultTimingPoolConfig) LoadshedConfig(string) loadshed.SnakeConfig {
	const (
		target       = 5 * time.Millisecond
		interval     = 20 * target
		minDropDelay = 100 * time.Millisecond
	)
	return loadshed.SnakeConfig{
		Mode: func() loadshed.Mode { return loadshed.ModeEnabled },
		CoDel: loadshed.CoDelConfig{
			IntervalNs:        func() int64 { return interval.Nanoseconds() },
			InitialIntervalNs: func() int64 { return interval.Nanoseconds() },
			TargetNs:          func() int64 { return target.Nanoseconds() },
			InitialTargetNs:   func() int64 { return target.Nanoseconds() },
			Exponent:          func() float64 { return 1 },
			MinDropDelayNs:    func() int64 { return minDropDelay.Nanoseconds() },
		},
	}
}

type mutableTestPoolConfig struct {
	mode atomic.Value
}

func newMutableTestPoolConfig(mode loadshed.Mode) *mutableTestPoolConfig {
	config := &mutableTestPoolConfig{}
	config.mode.Store(mode)
	return config
}

func (c *mutableTestPoolConfig) LoadshedConfig(string) loadshed.SnakeConfig {
	return loadshed.SnakeConfig{
		Mode: func() loadshed.Mode { return c.mode.Load().(loadshed.Mode) },
		CoDel: loadshed.CoDelConfig{
			IntervalNs:     func() int64 { return time.Second.Nanoseconds() },
			TargetNs:       func() int64 { return time.Second.Nanoseconds() },
			Exponent:       func() float64 { return 1 },
			MinDropDelayNs: func() int64 { return time.Second.Nanoseconds() },
		},
	}
}

func (c *mutableTestPoolConfig) setMode(mode loadshed.Mode) {
	c.mode.Store(mode)
}

func enqueueSnakeWaiter(wl *waitlist[*TestConn], value waiter[*TestConn]) *list.Element[waiter[*TestConn]] {
	elem := &list.Element[waiter[*TestConn]]{Value: value}
	elem.Value.request, _ = wl.snake.Enqueue(elem, loadshed.PriorityUndroppable, "")
	return elem
}

func TestWaitlistPoolCloseWithMultipleWaiters(t *testing.T) {
	wait := waitlist[*TestConn]{}
	wait.init("", nil)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	poolClose := make(chan struct{})
	const waiterCount = 2
	expireCount := atomic.Int32{}

	for range waiterCount {
		go func() {
			_, err := wait.waitForConn(ctx, nil, poolClose, 0, loadshed.PriorityUndroppable, "", false)

			if err != nil {
				expireCount.Add(1)
			}
		}()
	}

	close(poolClose)
	<-ctx.Done()

	assert.Eventually(t, func() bool {
		return expireCount.Load() == waiterCount
	}, 30*time.Second, 10*time.Millisecond)
}

func TestWaitlistOffUsesLegacyQueue(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("", nil)

	poolClose := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, loadshed.PriorityUndroppable, "", false)
		errs <- err
	}()

	require.Eventually(t, func() bool {
		return wl.numWaiting() == 1
	}, 30*time.Second, time.Millisecond)
	assert.Equal(t, 1, wl.list.Len())
	assert.Zero(t, wl.snake.Len())

	close(poolClose)
	assert.ErrorIs(t, <-errs, ErrConnPoolClosed)
}

func TestWaitlistWaiterCap(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("", nil)

	poolClose := make(chan struct{})
	const maxWaiters = 3

	errs := make(chan error, maxWaiters)
	for i := 1; i <= maxWaiters; i++ {
		go func() {
			_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, loadshed.PriorityUndroppable, "", false)
			errs <- err
		}()

		assert.Eventually(t, func() bool {
			return wl.numWaiting() == i
		}, 30*time.Second, 5*time.Millisecond)
	}

	_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, loadshed.PriorityUndroppable, "", false)
	assert.ErrorIs(t, err, ErrPoolWaiterCapReached)
	assert.Equal(t, maxWaiters, wl.numWaiting())

	close(poolClose)
	for range maxWaiters {
		assert.NotErrorIs(t, <-errs, ErrPoolWaiterCapReached)
	}
}

var allSnakeModes = []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled}

// leastImportantPriority is the least important droppable priority.
const leastImportantPriority = 100

// waitlistWaiters starts n waitForConn calls and returns their results.
func waitlistWaiters(wl *waitlist[*TestConn], ctx context.Context, poolClose chan struct{}, n int, maxWaiters uint, priority int, dryRun bool) chan error {
	errs := make(chan error, n)
	for range n {
		go func() {
			_, err := wl.waitForConn(ctx, nil, poolClose, maxWaiters, priority, "", dryRun)
			errs <- err
		}()
	}
	return errs
}

// receiveErr returns the next result from errs, failing the test instead of
// hanging if none arrives.
func receiveErr(t *testing.T, errs chan error) error {
	t.Helper()
	select {
	case err := <-errs:
		return err
	case <-time.After(10 * time.Second):
		require.Fail(t, "timed out waiting for a waiter to return")
		return nil
	}
}

// arriveAtCap makes one more waitForConn call and returns its result, failing
// instead of hanging if the call queues rather than being rejected.
func arriveAtCap(t *testing.T, wl *waitlist[*TestConn], ctx context.Context, maxWaiters uint, priority int) error {
	t.Helper()
	return receiveErr(t, waitlistWaiters(wl, ctx, make(chan struct{}), 1, maxWaiters, priority, false))
}

// Concurrent arrivals never push the waitlist past its cap, in any mode.
func TestWaitlistWaiterCapIsHardCeilingInEveryMode(t *testing.T) {
	for _, mode := range allSnakeModes {
		t.Run(string(mode), func(t *testing.T) {
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", newMutableTestPoolConfig(mode))
			var rejected atomic.Int32
			wl.onWaiterCapReached = func() { rejected.Add(1) }

			const (
				maxWaiters = 4
				arrivals   = 64
			)
			var maxSeen atomic.Int64
			stop := make(chan struct{})
			sampled := make(chan struct{})
			stopSampling := sync.OnceFunc(func() {
				close(stop)
				<-sampled
			})
			defer stopSampling()
			go func() {
				defer close(sampled)
				for {
					select {
					case <-stop:
						return
					default:
					}
					wl.mu.Lock()
					n := int64(wl.numWaiting())
					wl.mu.Unlock()
					if n > maxSeen.Load() {
						maxSeen.Store(n)
					}
				}
			}()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			errs := waitlistWaiters(&wl, ctx, make(chan struct{}), arrivals, maxWaiters, leastImportantPriority, false)
			for range arrivals - maxWaiters {
				assert.ErrorIs(t, receiveErr(t, errs), ErrPoolWaiterCapReached)
			}
			require.Eventually(t, func() bool {
				return wl.numWaiting() == maxWaiters
			}, 5*time.Second, time.Millisecond)
			stopSampling()

			assert.LessOrEqual(t, maxSeen.Load(), int64(maxWaiters))
			assert.Equal(t, int32(arrivals-maxWaiters), rejected.Load())
			assert.Zero(t, wl.snake.ShedCount())

			cancel()
			for range maxWaiters {
				assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			}
		})
	}
}

// At the cap in enabled mode an arrival that only ties the least important
// queued waiter is rejected and the queue is left alone. Undroppable waiters
// (moved in from the legacy list) count toward the cap and are never
// displaced.
func TestWaitlistWaiterCapEnabledRejectsArrivalAndKeepsQueue(t *testing.T) {
	for _, tt := range []struct {
		name        string
		initialMode loadshed.Mode
	}{
		{name: "droppable waiters", initialMode: loadshed.ModeEnabled},
		{name: "undroppable waiters", initialMode: loadshed.ModeOff},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := newMutableTestPoolConfig(tt.initialMode)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)
			var rejected atomic.Int32
			wl.onWaiterCapReached = func() { rejected.Add(1) }

			const maxWaiters = 3
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			errs := waitlistWaiters(&wl, ctx, make(chan struct{}), maxWaiters, maxWaiters, leastImportantPriority, false)
			require.Eventually(t, func() bool {
				return wl.numWaiting() == maxWaiters
			}, 5*time.Second, time.Millisecond)

			config.setMode(loadshed.ModeEnabled)
			// Apply the mode change; legacy waiters move into Snake as undroppable.
			wl.maybeStarvingCount()
			require.Equal(t, maxWaiters, wl.snake.Len())
			assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, leastImportantPriority), ErrPoolWaiterCapReached)
			assert.Equal(t, int32(1), rejected.Load())
			assert.Equal(t, maxWaiters, wl.snake.Len(), "queued waiters must stay in Snake")
			assert.Zero(t, wl.snake.ShedCount())

			cancel()
			for range maxWaiters {
				assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			}
		})
	}
}

// With Snake enabled, an arrival at the cap displaces the waiter Snake would
// shed next if it outranks it: it is undroppable, or strictly more important.
// The displaced waiter fails with ErrPoolLoadShed. Ties and less important
// arrivals are rejected, and undroppable waiters are never displaced.
func TestWaitlistWaiterCapDisplacesOutrankedWaiters(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", newMutableTestPoolConfig(loadshed.ModeEnabled))
	var capped atomic.Int32
	wl.onWaiterCapReached = func() { capped.Add(1) }

	const maxWaiters = 3
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Results of the droppable waiters by priority, and of the undroppable ones.
	results := map[int]chan error{}
	var undroppable []chan error
	queue := func(priority int) {
		errs := waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, priority, false)
		if priority == loadshed.PriorityUndroppable {
			undroppable = append(undroppable, errs)
		} else {
			results[priority] = errs
		}
	}
	for i, priority := range []int{20, 50, 80} {
		queue(priority)
		require.Eventually(t, func() bool {
			return wl.numWaiting() == i+1
		}, 5*time.Second, time.Millisecond)
	}

	arrivals := int32(0)
	for _, priority := range []int{80, 90} {
		arrivals++
		assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, priority), ErrPoolWaiterCapReached, "priority %d", priority)
	}

	// Each arrival displaces the least important droppable waiter left.
	for _, step := range []struct{ arrival, victim int }{
		{arrival: 10, victim: 80},
		{arrival: loadshed.PriorityUndroppable, victim: 50},
		{arrival: loadshed.PriorityUndroppable, victim: 20},
		{arrival: loadshed.PriorityUndroppable, victim: 10},
	} {
		arrivals++
		queue(step.arrival)
		assert.ErrorIs(t, receiveErr(t, results[step.victim]), ErrPoolLoadShed, "arrival %d should displace %d", step.arrival, step.victim)
		require.Eventually(t, func() bool {
			return wl.numWaiting() == maxWaiters
		}, 5*time.Second, time.Millisecond)
	}

	// Only undroppable waiters are left, and they are never displaced.
	arrivals++
	assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, loadshed.PriorityUndroppable), ErrPoolWaiterCapReached)
	assert.Equal(t, maxWaiters, wl.numWaiting())
	assert.Zero(t, wl.snake.ShedCount(), "displacements are not CoDel sheds")
	assert.Equal(t, arrivals, capped.Load(), "each arrival at the cap counts once, rejected or displacing")

	cancel()
	for _, errs := range undroppable {
		assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
	}
}

// A droppable arrival at the cap never displaces a consolidation leader,
// because the leader's followers would fail with it; it displaces a waiter
// without followers or is rejected. An undroppable arrival displaces a leader
// only when no waiter without followers is left.
func TestWaitlistWaiterCapDisplacementSparesLeaders(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", newMutableTestPoolConfig(loadshed.ModeEnabled))

	const maxWaiters = 2
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := func(priority int, key string) chan error {
		errs := make(chan error, 1)
		go func() {
			_, err := wl.waitForConn(ctx, nil, make(chan struct{}), maxWaiters, priority, key, false)
			errs <- err
		}()
		return errs
	}
	leader := start(leastImportantPriority, "hot")
	require.Eventually(t, func() bool {
		return wl.numWaiting() == 1
	}, 5*time.Second, time.Millisecond)
	plain := start(50, "")
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)
	wl.maybeInheritPriority("hot", leastImportantPriority)

	// The waiter without followers goes first, though it is more important.
	arrival := start(10, "")
	assert.ErrorIs(t, receiveErr(t, plain), ErrPoolLoadShed)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)

	// Now the arrival and the leader remain. A tie with the arrival is rejected.
	assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, 10), ErrPoolWaiterCapReached)

	// The arrival at priority 10 is now the only waiter without followers.
	undroppable := start(loadshed.PriorityUndroppable, "")
	assert.ErrorIs(t, receiveErr(t, arrival), ErrPoolLoadShed)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)
	assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, 1), ErrPoolWaiterCapReached, "a droppable arrival must not displace the leader")

	second := start(loadshed.PriorityUndroppable, "")
	assert.ErrorIs(t, receiveErr(t, leader), ErrPoolLoadShed, "an undroppable arrival displaces the leader last")

	cancel()
	for _, errs := range []chan error{undroppable, second} {
		assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
	}
}

// Only enabled mode displaces; off and shadow reject even an undroppable
// arrival, and dry-run admits it without displacing anyone.
func TestWaitlistWaiterCapDisplacementOnlyWhenEnforcedAndEnabled(t *testing.T) {
	for _, tt := range []struct {
		mode   loadshed.Mode
		dryRun bool
	}{
		{mode: loadshed.ModeOff},
		{mode: loadshed.ModeShadow},
		{mode: loadshed.ModeEnabled, dryRun: true},
	} {
		t.Run(fmt.Sprintf("%s dry-run=%v", tt.mode, tt.dryRun), func(t *testing.T) {
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", newMutableTestPoolConfig(tt.mode))
			var capped atomic.Int32
			wl.onWaiterCapReached = func() { capped.Add(1) }

			const maxWaiters = 2
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			errs := waitlistWaiters(&wl, ctx, make(chan struct{}), maxWaiters, maxWaiters, leastImportantPriority, tt.dryRun)
			require.Eventually(t, func() bool {
				return wl.numWaiting() == maxWaiters
			}, 5*time.Second, time.Millisecond)

			arrival := waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, loadshed.PriorityUndroppable, tt.dryRun)
			if tt.dryRun {
				require.Eventually(t, func() bool {
					return wl.numWaiting() == maxWaiters+1
				}, 5*time.Second, time.Millisecond)
			} else {
				assert.ErrorIs(t, receiveErr(t, arrival), ErrPoolWaiterCapReached)
				assert.Equal(t, maxWaiters, wl.numWaiting())
			}
			assert.Zero(t, wl.snake.ShedCount())
			assert.Equal(t, int32(1), capped.Load())

			cancel()
			for range maxWaiters {
				assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			}
			if tt.dryRun {
				assert.ErrorIs(t, receiveErr(t, arrival), context.Canceled)
			}
		})
	}
}

// The lock-free rejection stays priority-aware: an arrival that cannot
// displace anyone is rejected without the waitlist mutex, while one that can
// waits for the mutex and then displaces.
func TestWaitlistWaiterCapLockFreeRejectIsPriorityAware(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", newMutableTestPoolConfig(loadshed.ModeEnabled))

	const maxWaiters = 2
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errs := waitlistWaiters(&wl, ctx, make(chan struct{}), maxWaiters, maxWaiters, 50, false)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)

	wl.mu.Lock()
	for _, priority := range []int{50, 70} {
		select {
		case err := <-waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, priority, false):
			assert.ErrorIs(t, err, ErrPoolWaiterCapReached)
		case <-time.After(5 * time.Second):
			assert.Fail(t, "arrival that cannot displace waited for the waitlist mutex", "priority %d", priority)
		}
	}
	displacing := waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, 10, false)
	select {
	case err := <-displacing:
		assert.Fail(t, "arrival that can displace was rejected without the mutex", "err %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	wl.mu.Unlock()

	assert.ErrorIs(t, receiveErr(t, errs), ErrPoolLoadShed)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)

	cancel()
	assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
	assert.ErrorIs(t, receiveErr(t, displacing), context.Canceled)
}

// Dry-run never rejects, but counts each arrival that the cap would have
// rejected, in every mode.
func TestWaitlistWaiterCapDryRunCountsInEveryMode(t *testing.T) {
	for _, mode := range allSnakeModes {
		t.Run(string(mode), func(t *testing.T) {
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", newMutableTestPoolConfig(mode))
			var rejected atomic.Int32
			wl.onWaiterCapReached = func() { rejected.Add(1) }

			const (
				maxWaiters = 2
				arrivals   = 5
			)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var results []chan error
			for i := 1; i <= arrivals; i++ {
				results = append(results, waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, leastImportantPriority, true))
				require.Eventually(t, func() bool {
					return wl.numWaiting() == i
				}, 5*time.Second, time.Millisecond)
			}
			assert.Equal(t, int32(arrivals-maxWaiters), rejected.Load())
			assert.Zero(t, wl.snake.ShedCount())

			cancel()
			for _, errs := range results {
				assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			}
		})
	}
}

// Changing mode keeps the cap in force, including on the queue of waiters
// that moved between the legacy list and Snake.
func TestWaitlistWaiterCapAcrossModeChanges(t *testing.T) {
	config := newMutableTestPoolConfig(loadshed.ModeOff)
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", config)
	var rejected atomic.Int32
	wl.onWaiterCapReached = func() { rejected.Add(1) }

	const maxWaiters = 1
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errs := waitlistWaiters(&wl, ctx, make(chan struct{}), 1, maxWaiters, leastImportantPriority, false)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters
	}, 5*time.Second, time.Millisecond)

	for i, mode := range []loadshed.Mode{loadshed.ModeEnabled, loadshed.ModeShadow, loadshed.ModeEnabled, loadshed.ModeOff} {
		config.setMode(mode)
		assert.ErrorIs(t, arriveAtCap(t, &wl, ctx, maxWaiters, leastImportantPriority), ErrPoolWaiterCapReached, "mode %s", mode)
		assert.Equal(t, int32(i+1), rejected.Load(), "mode %s", mode)
		assert.Equal(t, maxWaiters, wl.numWaiting(), "mode %s", mode)
	}

	cancel()
	assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
}

// The lock-free early rejection stays in place in every mode: an arrival at
// the cap is rejected without waiting for the waitlist mutex.
func TestWaitlistWaiterCapRejectsWithoutLock(t *testing.T) {
	for _, mode := range allSnakeModes {
		t.Run(string(mode), func(t *testing.T) {
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", newMutableTestPoolConfig(mode))

			const maxWaiters = 2
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			errs := waitlistWaiters(&wl, ctx, make(chan struct{}), maxWaiters, maxWaiters, leastImportantPriority, false)
			require.Eventually(t, func() bool {
				return wl.numWaiting() == maxWaiters
			}, 5*time.Second, time.Millisecond)

			wl.mu.Lock()
			result := make(chan error, 1)
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), maxWaiters, leastImportantPriority, "", false)
				result <- err
			}()
			select {
			case err := <-result:
				assert.ErrorIs(t, err, ErrPoolWaiterCapReached)
			case <-time.After(5 * time.Second):
				assert.Fail(t, "arrival at the cap waited for the waitlist mutex")
			}
			wl.mu.Unlock()

			cancel()
			for range maxWaiters {
				assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			}
		})
	}
}

func TestWaitlistActiveModeMetric(t *testing.T) {
	exporterName := t.Name()
	t.Cleanup(func() {
		snakeModeGauges.Lock()
		delete(snakeModeGauges.byExporter, exporterName)
		snakeModeGauges.Unlock()
	})
	exporter := &fakeWaitlistStatsExporter{exporterName: exporterName}
	for _, tt := range []struct {
		poolName  string
		poolLabel string
	}{
		{poolName: "ConnPool", poolLabel: "oltp_read"},
		{poolName: "StreamConnPool", poolLabel: "olap_read"},
		{poolName: "TransactionPool", poolLabel: "dml"},
		{poolName: "FoundRowsPool", poolLabel: "dml_found_rows"},
	} {
		t.Run(tt.poolName, func(t *testing.T) {
			config := newMutableTestPoolConfig(loadshed.ModeOff)
			wl := waitlist[*TestConn]{}
			wl.init(tt.poolName, config)

			wl.registerStats(exporter, tt.poolName)

			require.NotNil(t, exporter.gauge)
			assert.Equal(t, "SnakeMode", exporter.metricName)
			assert.Equal(t, []string{"pool", "mode", "source"}, exporter.gauge.Labels())
			assertModes := func(actual, desired loadshed.Mode) {
				counts := exporter.gauge.Counts()
				for source, mode := range map[string]loadshed.Mode{"actual": actual, "desired": desired} {
					for _, candidate := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
						expected := int64(0)
						if candidate == mode {
							expected = 1
						}
						assert.Equal(t, expected, counts[tt.poolLabel+"."+string(candidate)+"."+source])
					}
				}
			}
			assertModes(loadshed.ModeOff, loadshed.ModeOff)
			actual := loadshed.ModeOff

			for _, mode := range []loadshed.Mode{loadshed.ModeShadow, loadshed.ModeEnabled, loadshed.ModeOff} {
				config.setMode(mode)
				assertModes(actual, mode)
				assert.Zero(t, wl.numWaiting())
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, loadshed.PriorityUndroppable, "", false)
				require.ErrorIs(t, err, context.Canceled)
				assertModes(mode, mode)
				actual = mode
			}

			replacement := waitlist[*TestConn]{}
			replacement.init(tt.poolName, newMutableTestPoolConfig(loadshed.ModeShadow))
			replacement.registerStats(exporter, tt.poolName)
			assertModes(loadshed.ModeShadow, loadshed.ModeShadow)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				for range 1000 {
					exporter.gauge.Counts()
				}
			}()
			for range 1000 {
				replacement.registerStats(exporter, tt.poolName)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("metric sampling did not finish")
			}
			assertModes(loadshed.ModeShadow, loadshed.ModeShadow)
		})
	}
	assert.Equal(t, 1, exporter.creates)
	assert.Len(t, exporter.gauge.Counts(), 24)
}

type histogramRecordingExporter struct {
	fakeWaitlistStatsExporter
	histograms map[string]*stats.Histogram
}

func (e *histogramRecordingExporter) NewHistogram(name, help string, cutoffs []int64) *stats.Histogram {
	h := stats.NewHistogram("", help, cutoffs)
	e.histograms[name] = h
	return h
}

func TestWaitlistStreamPoolSojournBucketsReachMinutes(t *testing.T) {
	exporterName := t.Name()
	t.Cleanup(func() {
		snakeModeGauges.Lock()
		delete(snakeModeGauges.byExporter, exporterName)
		snakeModeGauges.Unlock()
	})
	exporter := &histogramRecordingExporter{
		fakeWaitlistStatsExporter: fakeWaitlistStatsExporter{exporterName: exporterName},
		histograms:                make(map[string]*stats.Histogram),
	}
	for _, poolName := range []string{"ConnPool", "StreamConnPool", "TransactionPool", "FoundRowsPool"} {
		wl := waitlist[*TestConn]{}
		wl.init(poolName, newMutableTestPoolConfig(loadshed.ModeOff))
		wl.registerStats(exporter, poolName)
	}

	topCutoff := func(name string) time.Duration {
		h := exporter.histograms[name]
		require.NotNil(t, h, name)
		cutoffs := h.Cutoffs()
		return time.Duration(cutoffs[len(cutoffs)-1])
	}
	for _, name := range []string{"SnakeOlapReadSojournNs", "SnakeOlapReadIntervalObservedNs"} {
		assert.Equal(t, time.Minute, topCutoff(name), name)
	}
	for _, prefix := range []string{"SnakeOltpRead", "SnakeDml", "SnakeDmlFoundRows"} {
		assert.Equal(t, 500*time.Millisecond, topCutoff(prefix+"SojournNs"), prefix)
		assert.Equal(t, 500*time.Millisecond, topCutoff(prefix+"IntervalObservedNs"), prefix)
	}
	assert.Equal(t, 500*time.Millisecond, topCutoff("SnakeOlapReadDropTimerLagNs"))
}

func TestWaitlistLegacyPreservesSettingAffinityAndAging(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("", nil)

	foo := &list.Element[waiter[*TestConn]]{
		Value: waiter[*TestConn]{setting: sFoo, conn: make(chan *Pooled[*TestConn], 1)},
	}
	wl.list.PushBackValue(foo)
	bar := &list.Element[waiter[*TestConn]]{
		Value: waiter[*TestConn]{setting: sBar, conn: make(chan *Pooled[*TestConn], 1)},
	}
	wl.list.PushBackValue(bar)
	conn := &Pooled[*TestConn]{Conn: &TestConn{setting: sBar}}

	require.True(t, wl.tryReturnConn(conn))
	assert.Same(t, conn, <-bar.Value.conn)
	assert.Equal(t, uint32(1), foo.Value.age)
	assert.Zero(t, wl.maybeStarvingCount())

	foo.Value.age = 9
	bar = &list.Element[waiter[*TestConn]]{
		Value: waiter[*TestConn]{setting: sBar, conn: make(chan *Pooled[*TestConn], 1)},
	}
	wl.list.PushBackValue(bar)

	require.True(t, wl.tryReturnConn(conn))
	assert.Same(t, conn, <-foo.Value.conn)
}

func TestWaitlistSnakePreservesSettingAffinityAndAging(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", testPoolConfig{})

	foo := enqueueSnakeWaiter(&wl, waiter[*TestConn]{setting: sFoo, conn: make(chan *Pooled[*TestConn], 1)})
	bar := enqueueSnakeWaiter(&wl, waiter[*TestConn]{setting: sBar, conn: make(chan *Pooled[*TestConn], 1)})
	conn := &Pooled[*TestConn]{Conn: &TestConn{setting: sBar}}

	require.True(t, wl.tryReturnConn(conn))
	assert.Same(t, conn, <-bar.Value.conn)
	assert.Equal(t, uint32(1), foo.Value.age)
	assert.Zero(t, wl.maybeStarvingCount())

	foo.Value.age = 9
	enqueueSnakeWaiter(&wl, waiter[*TestConn]{setting: sBar, conn: make(chan *Pooled[*TestConn], 1)})

	require.True(t, wl.tryReturnConn(conn))
	assert.Same(t, conn, <-foo.Value.conn)
}

func TestWaitlistFallsBackWhenNoSettingMatches(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			var state TestState
			pool := NewPool(&Config[*TestConn]{Capacity: 1, PoolName: "ConnPool", PoolConfig: newMutableTestPoolConfig(mode)}).Open(newConnector(&state), nil)
			t.Cleanup(pool.Close)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			conn, err := pool.Get(ctx, sFoo)
			require.NoError(t, err)
			t.Cleanup(func() {
				if conn != nil {
					conn.Recycle()
				}
			})

			errs := make(chan error, 1)
			go func() {
				returned, err := pool.Get(ctx, nil)
				if returned != nil {
					returned.Recycle()
				}
				errs <- err
			}()
			require.Eventually(t, func() bool { return pool.wait.numWaiting() == 1 }, 30*time.Second, time.Millisecond)
			conn.Recycle()
			conn = nil
			require.NoError(t, <-errs)
			assert.Zero(t, pool.wait.numWaiting())
		})
	}
}

func TestWaitlistSnakePreservesStarvationCount(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", testPoolConfig{})

	enqueueSnakeWaiter(&wl, waiter[*TestConn]{conn: make(chan *Pooled[*TestConn], 1), age: 1})
	enqueueSnakeWaiter(&wl, waiter[*TestConn]{conn: make(chan *Pooled[*TestConn], 1)})

	assert.Equal(t, 1, wl.maybeStarvingCount())
}

func TestWaitlistShedsQueuedRequests(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", testPoolConfig{})

	poolClose := make(chan struct{})
	t.Cleanup(func() {
		close(poolClose)
	})

	errs := make(chan error, 6)
	var waiting atomic.Int32
	wl.onWait = func() {
		waiting.Add(1)
	}
	for range 6 {
		go func() {
			_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, 100, "", false)
			errs <- err
		}()
	}

	require.Eventually(t, func() bool {
		return waiting.Load() == 6
	}, 30*time.Second, time.Millisecond)
	select {
	case err := <-errs:
		require.ErrorIs(t, err, ErrPoolLoadShed)
	case <-time.After(30 * time.Second):
		require.Fail(t, "timed out waiting for Snake to shed a waiter")
	}
}

func TestWaitlistShedsLowestPrioritiesAndPreservesUndroppable(t *testing.T) {
	type result struct {
		priority int
		err      error
	}

	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", testPoolConfig{minDropDelay: time.Second})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	results := make(chan result, 7)
	for _, priority := range []int{0, 20, 40, 60, 70, 80, 100} {
		go func() {
			_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, priority, "", false)
			results <- result{priority: priority, err: err}
		}()
	}
	require.Eventually(t, func() bool {
		return wl.numWaiting() == 7
	}, time.Second, time.Millisecond)

	time.Sleep(2 * time.Millisecond)
	wl.mu.Lock()
	generation := wl.snake.LockedDropTimerGeneration()
	wl.mu.Unlock()
	wl.runDropTimer(generation)

	dropped := make([]int, 0, 2)
	for range 2 {
		result := <-results
		require.ErrorIs(t, result.err, ErrPoolLoadShed)
		dropped = append(dropped, result.priority)
	}
	assert.ElementsMatch(t, []int{80, 100}, dropped)

	cancel()
	for range 5 {
		result := <-results
		assert.ErrorIs(t, result.err, context.Canceled)
	}
	assert.Zero(t, wl.numWaiting())
}

func TestWaitlistDropTimerAndCancellationRace(t *testing.T) {
	for range 50 {
		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", testPoolConfig{minDropDelay: time.Second})

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 8)
		for range 8 {
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, 100, "", false)
				errs <- err
			}()
		}
		require.Eventually(t, func() bool {
			return wl.numWaiting() == 8
		}, time.Second, time.Millisecond)

		time.Sleep(2 * time.Millisecond)
		wl.mu.Lock()
		generation := wl.snake.LockedDropTimerGeneration()
		wl.mu.Unlock()
		var race sync.WaitGroup
		race.Add(2)
		go func() {
			defer race.Done()
			cancel()
		}()
		go func() {
			defer race.Done()
			wl.runDropTimer(generation)
		}()
		race.Wait()

		for range 8 {
			err := <-errs
			assert.True(t, errors.Is(err, context.Canceled) || errors.Is(err, ErrPoolLoadShed), "unexpected error: %v", err)
		}
		assert.Zero(t, wl.numWaiting())
	}
}

func TestWaitlistMovesQueuedRequestsBetweenLegacyAndSnake(t *testing.T) {
	config := newMutableTestPoolConfig(loadshed.ModeOff)
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", config)

	poolClose := make(chan struct{})
	errs := make(chan error, 3)
	for range 3 {
		go func() {
			_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, loadshed.PriorityUndroppable, "", false)
			errs <- err
		}()
	}

	require.Eventually(t, func() bool {
		return wl.numWaiting() == 3
	}, 30*time.Second, time.Millisecond)
	assert.Equal(t, 3, wl.list.Len())
	assert.Zero(t, wl.snake.Len())

	config.setMode(loadshed.ModeShadow)
	assert.Equal(t, 3, wl.maybeStarvingCount())
	assert.Zero(t, wl.list.Len())
	assert.Equal(t, 3, wl.snake.Len())

	config.setMode(loadshed.ModeOff)
	assert.Equal(t, 3, wl.maybeStarvingCount())
	assert.Equal(t, 3, wl.list.Len())
	assert.Zero(t, wl.snake.Len())

	config.setMode(loadshed.ModeEnabled)
	assert.Equal(t, 3, wl.maybeStarvingCount())
	assert.Zero(t, wl.list.Len())
	assert.Equal(t, 3, wl.snake.Len())

	config.setMode(loadshed.ModeOff)
	assert.Equal(t, 3, wl.maybeStarvingCount())
	assert.Equal(t, 3, wl.list.Len())
	assert.Zero(t, wl.snake.Len())

	close(poolClose)
	for range 3 {
		assert.ErrorIs(t, <-errs, ErrConnPoolClosed)
	}
}

func TestWaitlistTransitionDoesNotHideWaitersFromConnectionHandoff(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("", nil)

	assert.False(t, wl.shouldTryReturnConn())
	wl.transitioning.Store(true)
	assert.True(t, wl.shouldTryReturnConn())
	wl.transitioning.Store(false)
	assert.False(t, wl.shouldTryReturnConn())
}

func TestWaitlistCancellationAcrossQueueTransitions(t *testing.T) {
	tests := []struct {
		name string
		from loadshed.Mode
		via  []loadshed.Mode
		to   loadshed.Mode
	}{
		{name: "legacy to snake", from: loadshed.ModeOff, to: loadshed.ModeShadow},
		{name: "snake to legacy", from: loadshed.ModeShadow, to: loadshed.ModeOff},
		{name: "snake round trip", from: loadshed.ModeShadow, via: []loadshed.Mode{loadshed.ModeOff}, to: loadshed.ModeEnabled},
		{name: "legacy round trip", from: loadshed.ModeOff, via: []loadshed.Mode{loadshed.ModeEnabled, loadshed.ModeOff}, to: loadshed.ModeShadow},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := newMutableTestPoolConfig(tt.from)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)

			ctx, cancel := context.WithCancel(t.Context())
			errs := make(chan error, 1)
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, loadshed.PriorityUndroppable, "", false)
				errs <- err
			}()

			require.Eventually(t, func() bool {
				return wl.numWaiting() == 1
			}, 30*time.Second, time.Millisecond)

			for _, mode := range tt.via {
				config.setMode(mode)
				wl.maybeStarvingCount()
			}
			config.setMode(tt.to)
			cancel()
			assert.ErrorIs(t, receiveErr(t, errs), context.Canceled)
			assert.Zero(t, wl.numWaiting())
			assert.Zero(t, wl.list.Len())
			assert.Zero(t, wl.snake.Len())
		})
	}
}

// A wave of context cancellations after a mode round trip must cost O(1) per
// waiter. Every waiter here entered Snake, moved to the legacy list and moved
// back, so none of them holds the request from its own enqueue.
func TestWaitlistCancelAfterModeRoundTripIsConstantTime(t *testing.T) {
	n := 50_000
	if race.Enabled {
		n = 20_000
	}
	config := newMutableTestPoolConfig(loadshed.ModeShadow)
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", config)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errs := waitlistWaiters(&wl, ctx, make(chan struct{}), n, 0, leastImportantPriority, false)
	require.Eventually(t, func() bool {
		return wl.numWaiting() == n
	}, time.Minute, time.Millisecond)

	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeEnabled} {
		config.setMode(mode)
		wl.maybeStarvingCount()
	}
	require.Equal(t, n, wl.snake.Len())

	start := time.Now()
	cancel()
	for range n {
		require.ErrorIs(t, receiveErr(t, errs), context.Canceled)
	}
	elapsed := time.Since(start)
	t.Logf("cancelled %d migrated waiters in %v", n, elapsed)
	assert.Zero(t, wl.numWaiting())
	assert.Less(t, elapsed, time.Second)
}

func TestWaitlistSnakeCancelVsConnectionHandoff(t *testing.T) {
	type waitResult struct {
		conn *Pooled[*TestConn]
		err  error
	}

	for range 1000 {
		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", newMutableTestPoolConfig(loadshed.ModeShadow))

		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan waitResult, 1)
		go func() {
			conn, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, loadshed.PriorityUndroppable, "", false)
			result <- waitResult{conn: conn, err: err}
		}()

		require.Eventually(t, func() bool {
			return wl.numWaiting() == 1
		}, time.Second, time.Millisecond)

		conn := &Pooled[*TestConn]{Conn: &TestConn{}}
		start := make(chan struct{})
		handoff := make(chan bool, 1)
		cancelled := make(chan struct{})
		go func() {
			<-start
			handoff <- wl.tryReturnConn(conn)
		}()
		go func() {
			<-start
			cancel()
			close(cancelled)
		}()
		close(start)

		<-cancelled
		handedOff := <-handoff
		got := <-result
		if handedOff {
			assert.Same(t, conn, got.conn)
			assert.NoError(t, got.err)
		} else {
			assert.Nil(t, got.conn)
			assert.ErrorIs(t, got.err, context.Canceled)
		}
		assert.Zero(t, wl.numWaiting())
	}
}

func TestWaitlistWaiterCapDryRun(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("", nil)

	capReachedCount := atomic.Int32{}
	wl.onWaiterCapReached = func() {
		capReachedCount.Add(1)
	}

	poolClose := make(chan struct{})
	const maxWaiters = 3

	errs := make(chan error, maxWaiters+1)
	for i := 1; i <= maxWaiters; i++ {
		go func() {
			_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, loadshed.PriorityUndroppable, "", true)
			errs <- err
		}()

		assert.Eventually(t, func() bool {
			return wl.numWaiting() == i
		}, 30*time.Second, 5*time.Millisecond)
	}

	go func() {
		_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, loadshed.PriorityUndroppable, "", true)
		errs <- err
	}()

	assert.Eventually(t, func() bool {
		return wl.numWaiting() == maxWaiters+1
	}, 30*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(1), capReachedCount.Load())

	close(poolClose)
	for range maxWaiters + 1 {
		assert.NotErrorIs(t, <-errs, ErrPoolWaiterCapReached)
	}
}
