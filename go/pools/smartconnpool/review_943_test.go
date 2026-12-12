//go:build review943

/*
Copyright 2026 The Vitess Authors.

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

// Review tests for slackhq/vitess#943. Run with:
//
//	go test -tags=review943 -race -count=1 -run=Review943 -v ./go/pools/smartconnpool/
//
// TestReview943_Bug_*  assert an invariant the review expects to hold; a failure is the proof.
// TestReview943_Char_* characterize behavior and log measurements; they pass.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/list"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

type review943PoolConfig struct {
	mode      atomic.Value
	modeCalls atomic.Int64
	skipCount bool
	target    time.Duration
	interval  time.Duration
	minDelay  time.Duration
}

func newReview943PoolConfig(mode loadshed.Mode, target, interval, minDelay time.Duration) *review943PoolConfig {
	c := &review943PoolConfig{target: target, interval: interval, minDelay: minDelay}
	c.mode.Store(mode)
	return c
}

// review943ProdLike mirrors tabletenv.LoadshedConfig.CoDelConfig() with the oltp-read
// defaults: target 5ms, interval-ratio 20, exponent 1, minimum timer delay 100ms.
func review943ProdLike(mode loadshed.Mode) *review943PoolConfig {
	return newReview943PoolConfig(mode, 5*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond)
}

func (c *review943PoolConfig) setMode(mode loadshed.Mode) {
	c.mode.Store(mode)
}

func (c *review943PoolConfig) LoadshedConfig(string) loadshed.SnakeConfig {
	return loadshed.SnakeConfig{
		Mode: func() loadshed.Mode {
			if !c.skipCount {
				c.modeCalls.Add(1)
			}
			return c.mode.Load().(loadshed.Mode)
		},
		CoDel: loadshed.CoDelConfig{
			IntervalNs:        func() int64 { return c.interval.Nanoseconds() },
			InitialIntervalNs: func() int64 { return c.interval.Nanoseconds() },
			TargetNs:          func() int64 { return c.target.Nanoseconds() },
			InitialTargetNs:   func() int64 { return c.target.Nanoseconds() },
			Exponent:          func() float64 { return 1 },
			MinDropDelayNs:    func() int64 { return c.minDelay.Nanoseconds() },
		},
	}
}

// review943StalledPool exhausts a 4-connection pool, queues 40 waiters, optionally adds
// arrivals at the given offsets from the first waiter, and then lets nothing else happen
// for 3 seconds: no arrivals and no connection returns. It reports how many waiters
// Snake shed and how many are still queued.
func review943StalledPool(t *testing.T, lateArrivals ...time.Duration) (shed int64, queued int) {
	var state TestState
	pool := NewPool(&Config[*TestConn]{
		Capacity:   4,
		PoolName:   "ConnPool",
		PoolConfig: review943ProdLike(loadshed.ModeEnabled),
	}).Open(newConnector(&state), nil)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	held := make([]*Pooled[*TestConn], 4)
	for i := range held {
		conn, err := pool.Get(ctx, nil)
		require.NoError(t, err)
		held[i] = conn
	}

	var wg sync.WaitGroup
	get := func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if conn, _ := pool.Get(ctx, nil); conn != nil {
				conn.Recycle()
			}
		}()
	}
	enqueued := func() int { return pool.wait.numWaiting() + int(pool.wait.snake.ShedCount()) }

	start := time.Now()
	for range 40 {
		get()
	}
	require.Eventually(t, func() bool { return enqueued() == 40 }, 30*time.Second, 100*time.Microsecond)
	for i, offset := range lateArrivals {
		time.Sleep(time.Until(start.Add(offset)))
		get()
		require.Eventually(t, func() bool { return enqueued() == 41+i }, 30*time.Second, 100*time.Microsecond)
	}

	time.Sleep(time.Until(start.Add(3 * time.Second)))
	shed, queued = pool.wait.snake.ShedCount(), pool.wait.numWaiting()

	cancel()
	wg.Wait()
	for _, conn := range held {
		conn.Recycle()
	}
	return shed, queued
}

// Control: with no arrivals after the initial burst, the backstop timer keeps firing
// and sheds the stalled queue down to the 4-waiter floor.
func TestReview943_Char_StalledPoolIsShedToFloorByBackstopTimer(t *testing.T) {
	shed, queued := review943StalledPool(t)
	t.Logf("3s after the stall began: shed=%d queued=%d", shed, queued)
	assert.Equal(t, 4, queued)
	assert.EqualValues(t, 36, shed)
}

// Same pool, real timers, production defaults. Two more requests arrive 165ms and 192ms
// after the first waiter, between two timer fires, and then the stall is total. Each of
// those arrivals sheds one request and pushes the next drop time past the timer that is
// already pending (it was armed for the 100ms minimum delay). That timer fires on
// schedule, finds nothing due, and is not re-armed.
func TestReview943_Bug_StalledPoolKeepsWaitersQueuedAfterLateArrivals(t *testing.T) {
	shed, queued := review943StalledPool(t, 165*time.Millisecond, 192*time.Millisecond)
	t.Logf("3s after the stall began: shed=%d queued=%d", shed, queued)
	assert.LessOrEqual(t, queued, 4,
		"%d waiters are still queued 3s into a total stall; Snake shed %d and then stopped because no backstop timer is armed", queued, shed)
}

// The no-wait path must not pay for Snake in any mode: no Mode callback, no waitlist lock.
func TestReview943_Char_NoWaitPathNeverCallsMode(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			var state TestState
			config := review943ProdLike(mode)
			pool := NewPool(&Config[*TestConn]{Capacity: 2, PoolName: "ConnPool", PoolConfig: config}).Open(newConnector(&state), nil)
			defer pool.Close()
			config.modeCalls.Store(0)

			for range 10000 {
				conn, err := pool.Get(t.Context(), nil)
				require.NoError(t, err)
				conn.Recycle()
			}
			// Let the 100ms starvation worker tick a few times as well.
			time.Sleep(350 * time.Millisecond)
			assert.Zero(t, config.modeCalls.Load(), "Mode callback calls on the no-wait path")
		})
	}
}

// Counts Mode callback invocations per waitlist operation. Each one runs under the
// waitlist mutex; with enabled-replicas each one also takes the state manager mutex.
func TestReview943_Char_ModeCallbackCallsPerOperation(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			// An hour-long interval keeps the real drop timer out of the counts.
			config := newReview943PoolConfig(mode, time.Hour, time.Hour, time.Hour)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)

			measure := func(op func()) int64 {
				before := config.modeCalls.Load()
				op()
				return config.modeCalls.Load() - before
			}
			enqueue := func(ctx context.Context, want int) chan error {
				errs := make(chan error, 1)
				go func() {
					_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, false)
					errs <- err
				}()
				require.Eventually(t, func() bool { return wl.numWaiting() == want }, 30*time.Second, 100*time.Microsecond)
				return errs
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var first, second chan error
			firstEnqueue := measure(func() { first = enqueue(t.Context(), 1) })
			secondEnqueue := measure(func() { second = enqueue(ctx, 2) })
			starvation := measure(func() { wl.maybeStarvingCount() })
			timer := measure(func() { wl.runDropTimer() })
			handoff := measure(func() {
				require.True(t, wl.tryReturnConn(&Pooled[*TestConn]{Conn: &TestConn{}}))
				require.NoError(t, <-first)
			})
			cancelled := measure(func() {
				cancel()
				require.ErrorIs(t, <-second, context.Canceled)
			})
			require.Zero(t, wl.numWaiting())

			t.Logf("mode %-7s Mode() calls: first enqueue=%d, next enqueue=%d, connection return=%d, cancel=%d, timer fire=%d, starvation tick=%d",
				mode, firstEnqueue, secondEnqueue, handoff, cancelled, timer, starvation)
			if mode == loadshed.ModeOff {
				for _, calls := range []int64{firstEnqueue, secondEnqueue, handoff, cancelled, timer, starvation} {
					assert.EqualValues(t, 1, calls, "off mode costs exactly one Mode call per waitlist lock")
				}
			}
		})
	}
}

// Contended Get/Recycle (4 connections, 16 goroutines per P) in each mode on the PR head.
// "enabled+mutex" adds an uncontended mutex to the Mode callback, standing in for the
// state manager lock that enabled-replicas takes.
//
//	go test -tags=review943 -run=^$ -bench=Review943_Modes -benchmem -count=6 ./go/pools/smartconnpool/
func BenchmarkReview943_Modes_GetRecycle_Contended(b *testing.B) {
	for _, tc := range []struct {
		name  string
		mode  loadshed.Mode
		mutex bool
	}{
		{name: "off", mode: loadshed.ModeOff},
		{name: "shadow", mode: loadshed.ModeShadow},
		{name: "enabled", mode: loadshed.ModeEnabled},
		{name: "enabled+mutex", mode: loadshed.ModeEnabled, mutex: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			base := review943ProdLike(tc.mode)
			base.skipCount = true
			var poolConfig PoolConfig = base
			if tc.mutex {
				poolConfig = review943MutexModeConfig{base}
			}
			pool := NewPool(&Config[*StressConn]{Capacity: 4, PoolName: "ConnPool", PoolConfig: poolConfig}).
				Open(func(context.Context) (*StressConn, error) { return &StressConn{}, nil }, nil)
			defer pool.Close()
			ctx := context.Background()
			var shed atomic.Int64

			b.ReportAllocs()
			b.SetParallelism(16)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					conn, err := pool.Get(ctx, nil)
					if err != nil {
						if errors.Is(err, ErrPoolLoadShed) {
							shed.Add(1)
							continue
						}
						b.Error(err)
						return
					}
					runtime.Gosched()
					conn.Recycle()
				}
			})
			b.ReportMetric(float64(shed.Load())/float64(b.N), "shed/op")
		})
	}
}

type review943MutexModeConfig struct {
	*review943PoolConfig
}

func (c review943MutexModeConfig) LoadshedConfig(name string) loadshed.SnakeConfig {
	var mu sync.Mutex
	config := c.review943PoolConfig.LoadshedConfig(name)
	mode := config.Mode
	config.Mode = func() loadshed.Mode {
		mu.Lock()
		defer mu.Unlock()
		return mode()
	}
	return config
}

type review943Outcome struct {
	waiter int
	conn   int64
	err    error
}

// review943Waiters starts waiters one at a time, so their queue order is their index.
type review943Waiters struct {
	t        *testing.T
	wl       *waitlist[*TestConn]
	next     int
	outcomes chan review943Outcome
}

func (w *review943Waiters) add(n int) {
	for range n {
		idx := w.next
		w.next++
		go func() {
			conn, err := w.wl.waitForConn(w.t.Context(), nil, make(chan struct{}), 0, false)
			outcome := review943Outcome{waiter: idx, conn: -1, err: err}
			if conn != nil {
				outcome.conn = conn.Conn.num
			}
			w.outcomes <- outcome
		}()
		require.Eventually(w.t, func() bool {
			return w.wl.numWaiting()+int(w.wl.snake.ShedCount()) == w.next
		}, 30*time.Second, 50*time.Microsecond)
	}
}

func (w *review943Waiters) collect(n int) []review943Outcome {
	outcomes := make([]review943Outcome, 0, n)
	for range n {
		select {
		case outcome := <-w.outcomes:
			outcomes = append(outcomes, outcome)
		case <-time.After(30 * time.Second):
			require.Fail(w.t, "timed out waiting for waiter outcomes")
		}
	}
	sort.Slice(outcomes, func(i, j int) bool { return outcomes[i].waiter < outcomes[j].waiter })
	return outcomes
}

// off -> enabled with 20 requests already queued and 20 more arriving after the change.
// Checks what the mode change does to requests in flight: none is lost, the ones queued
// before the change are never shed, and FIFO order is preserved.
func TestReview943_Char_OffToEnabledUnderLoad(t *testing.T) {
	// The 200ms interval lets all arrivals finish before the first drop is due, so the
	// episode is driven by the timer alone.
	config := newReview943PoolConfig(loadshed.ModeOff, time.Millisecond, 200*time.Millisecond, time.Millisecond)
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", config)
	waiters := &review943Waiters{t: t, wl: &wl, outcomes: make(chan review943Outcome, 64)}

	waiters.add(20)
	require.Equal(t, 20, wl.list.Len())

	config.setMode(loadshed.ModeEnabled)
	// The change is applied by the next waitlist operation; here, the starvation worker's.
	wl.maybeStarvingCount()
	require.Zero(t, wl.list.Len())
	require.Equal(t, 20, wl.snake.Len())

	waiters.add(20)
	require.Eventually(t, func() bool { return wl.snake.ShedCount() == 16 }, 30*time.Second, time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 16, wl.snake.ShedCount(), "shedding stops at the 4-waiter floor")
	require.Equal(t, 24, wl.numWaiting())

	shed := waiters.collect(16)
	for i, outcome := range shed {
		assert.Equal(t, 20+i, outcome.waiter, "the oldest requests that arrived after the change are shed")
		assert.ErrorIs(t, outcome.err, ErrPoolLoadShed)
	}

	for i := range 24 {
		require.True(t, wl.tryReturnConn(&Pooled[*TestConn]{Conn: &TestConn{num: int64(i)}}))
	}
	served := waiters.collect(24)
	for i, outcome := range served {
		require.NoError(t, outcome.err)
		want := i
		if i >= 20 {
			want = 36 + i - 20
		}
		assert.Equal(t, want, outcome.waiter)
		assert.EqualValues(t, i, outcome.conn, "connections are handed out in queue order")
	}
	assert.Zero(t, wl.numWaiting())
}

// enabled -> off in the middle of a shedding episode. Shedding must stop at once and the
// remaining requests must be served in order.
func TestReview943_Char_EnabledToOffMidEpisode(t *testing.T) {
	config := newReview943PoolConfig(loadshed.ModeEnabled, time.Millisecond, 200*time.Millisecond, time.Millisecond)
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", config)
	waiters := &review943Waiters{t: t, wl: &wl, outcomes: make(chan review943Outcome, 64)}

	waiters.add(30)
	require.Eventually(t, func() bool { return wl.snake.ShedCount() >= 3 }, 30*time.Second, 100*time.Microsecond)

	config.setMode(loadshed.ModeOff)
	wl.maybeStarvingCount()
	shedCount := int(wl.snake.ShedCount())
	require.Less(t, shedCount, 26, "the change must land before the episode ends for this test to mean anything")
	require.Zero(t, wl.snake.Len())
	require.Equal(t, 30-shedCount, wl.list.Len())

	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, shedCount, wl.snake.ShedCount(), "no request is shed after the change to off")

	shed := waiters.collect(shedCount)
	for i, outcome := range shed {
		assert.Equal(t, i, outcome.waiter)
		assert.ErrorIs(t, outcome.err, ErrPoolLoadShed)
	}
	for i := range 30 - shedCount {
		require.True(t, wl.tryReturnConn(&Pooled[*TestConn]{Conn: &TestConn{num: int64(i)}}))
	}
	for i, outcome := range waiters.collect(30 - shedCount) {
		require.NoError(t, outcome.err)
		assert.Equal(t, shedCount+i, outcome.waiter)
		assert.EqualValues(t, i, outcome.conn)
	}
	assert.Zero(t, wl.numWaiting())
	t.Logf("shed before the change: %d; served in order after it: %d", shedCount, 30-shedCount)
}

// A mode change moves every queued waiter between the legacy list and Snake inside one
// critical section. Run without -race for meaningful timings.
func TestReview943_Char_TransitionCostUnderLock(t *testing.T) {
	for _, n := range []int{1000, 10000, 50000} {
		config := newReview943PoolConfig(loadshed.ModeOff, time.Hour, time.Hour, time.Hour)
		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", config)
		for range n {
			wl.list.PushBackValue(&list.Element[waiter[*TestConn]]{
				Value: waiter[*TestConn]{conn: make(chan *Pooled[*TestConn], 1)},
			})
		}

		transition := func(mode loadshed.Mode) time.Duration {
			config.setMode(mode)
			wl.mu.Lock()
			start := time.Now()
			dropped := wl.transitionLocked()
			elapsed := time.Since(start)
			wl.mu.Unlock()
			require.Empty(t, dropped)
			require.Equal(t, n, wl.numWaiting())
			return elapsed
		}
		toSnake := transition(loadshed.ModeEnabled)
		require.Equal(t, n, wl.snake.Len())
		toLegacy := transition(loadshed.ModeOff)
		require.Equal(t, n, wl.list.Len())
		t.Logf("%5d queued waiters: off->enabled holds the pool mutex %v, enabled->off %v", n, toSnake, toLegacy)
	}
}

// Overload with real shedding, context timeouts, and the mode changing every 1-20ms.
// Invariants: no connection is handed to two requests, every shed is delivered to
// exactly one request, nothing is left queued, and the pool works afterwards.
func TestReview943_Char_ModeFlappingUnderOverload(t *testing.T) {
	const (
		workers  = 32
		capacity = 2
		duration = 5 * time.Second
	)
	config := newReview943PoolConfig(loadshed.ModeOff, 500*time.Microsecond, 2*time.Millisecond, 100*time.Microsecond)
	pool := NewPool(&Config[*StressConn]{Capacity: capacity, PoolName: "ConnPool", PoolConfig: config}).
		Open(func(context.Context) (*StressConn, error) { return &StressConn{}, nil }, nil)
	defer pool.Close()

	stopAt := time.Now().Add(duration)
	var served, shed, timedOut, other atomic.Int64
	var transitions [3]atomic.Int64
	ownerRace := make(chan error, workers)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		modes := []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled, loadshed.ModeShadow, loadshed.ModeEnabled, loadshed.ModeOff, loadshed.ModeEnabled}
		for i := 0; time.Now().Before(stopAt); i++ {
			mode := modes[i%len(modes)]
			config.setMode(mode)
			switch mode {
			case loadshed.ModeOff:
				transitions[0].Add(1)
			case loadshed.ModeShadow:
				transitions[1].Add(1)
			case loadshed.ModeEnabled:
				transitions[2].Add(1)
			}
			time.Sleep(time.Duration(1+rand.IntN(20)) * time.Millisecond)
		}
	}()
	for w := range workers {
		tid := int32(w + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stopAt) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+rand.IntN(8))*time.Millisecond)
				conn, err := pool.Get(ctx, nil)
				cancel()
				switch {
				case err == nil:
					if previous := conn.Conn.owner.Swap(tid); previous != 0 {
						ownerRace <- fmt.Errorf("connection handed to %d while owned by %d", tid, previous)
					}
					time.Sleep(300 * time.Microsecond)
					conn.Conn.owner.Store(0)
					conn.Recycle()
					served.Add(1)
				case errors.Is(err, ErrPoolLoadShed):
					shed.Add(1)
				case errors.Is(err, ErrTimeout), errors.Is(err, ErrCtxTimeout):
					timedOut.Add(1)
				default:
					other.Add(1)
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(duration + 30*time.Second):
		require.Fail(t, "workers did not finish: a request is stuck in the waitlist")
	}

	t.Logf("served=%d shed=%d timedOut=%d other=%d; mode set to off %d times, shadow %d, enabled %d",
		served.Load(), shed.Load(), timedOut.Load(), other.Load(), transitions[0].Load(), transitions[1].Load(), transitions[2].Load())
	select {
	case err := <-ownerRace:
		require.NoError(t, err)
	default:
	}
	assert.Zero(t, other.Load(), "unexpected errors")
	assert.Positive(t, served.Load())
	assert.Positive(t, shed.Load(), "the run must include real shedding")
	assert.Positive(t, timedOut.Load(), "the run must include cancellations")
	assert.Equal(t, pool.wait.snake.ShedCount(), shed.Load(), "every shed is delivered to exactly one request")
	assert.Zero(t, pool.wait.numWaiting(), "nothing is left in the waitlist")
	assert.Zero(t, pool.InUse(), "every connection came back")

	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
		config.setMode(mode)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		conn, err := pool.Get(ctx, nil)
		cancel()
		require.NoError(t, err, "pool is usable in mode %s after the run", mode)
		conn.Recycle()
	}
}
