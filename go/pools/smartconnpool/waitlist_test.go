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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/list"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

type fakeWaitlistStatsExporter struct {
	exporterName string
	metricName   string
	gauge        *stats.GaugesFuncWithMultiLabels
	creates      int

	shadowCensored func() int64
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

func (e *fakeWaitlistStatsExporter) NewCounterFunc(name, _ string, sample func() int64) *stats.CounterFunc {
	if name == "InitialTargetShadow20xCensoredCount" {
		e.shadowCensored = sample
	}
	return nil
}

func (e *fakeWaitlistStatsExporter) NewCountersFuncWithMultiLabels(_ string, help string, labels []string, sample func() map[string]int64) *stats.CountersFuncWithMultiLabels {
	return stats.NewCountersFuncWithMultiLabels("", help, labels, sample)
}

func (e *fakeWaitlistStatsExporter) NewHistogram(_ string, help string, cutoffs []int64) *stats.Histogram {
	return stats.NewHistogram("", help, cutoffs)
}

type testPoolConfig struct {
	minDropDelay    time.Duration
	initialInterval time.Duration
	mode            func() loadshed.Mode
	onMinDropDelay  func()
}

func (c testPoolConfig) LoadshedConfig(string) loadshed.SnakeConfig {
	mode := c.mode
	if mode == nil {
		mode = func() loadshed.Mode { return loadshed.ModeEnabled }
	}
	minDropDelay := c.minDropDelay
	if minDropDelay == 0 {
		minDropDelay = time.Millisecond
	}
	return loadshed.SnakeConfig{
		Mode: mode,
		CoDel: loadshed.CoDelConfig{
			IntervalNs:        func() int64 { return time.Millisecond.Nanoseconds() },
			InitialIntervalNs: func() int64 { return c.initialInterval.Nanoseconds() },
			TargetNs:          func() int64 { return time.Millisecond.Nanoseconds() },
			InitialTargetNs:   func() int64 { return time.Millisecond.Nanoseconds() },
			Exponent:          func() float64 { return 1 },
			MinDropDelayNs: func() int64 {
				if c.onMinDropDelay != nil {
					c.onMinDropDelay()
				}
				return minDropDelay.Nanoseconds()
			},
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
	wl.snake.Enqueue(elem, loadshed.PriorityUndroppable)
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
			_, err := wait.waitForConn(ctx, nil, poolClose, 0, 0, false)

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
		_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, 0, false)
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

func TestWaitlistMemoryPressureHeadDrop(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", newMutableTestPoolConfig(mode))
			var pressure atomic.Bool
			wl.memoryPressure = pressure.Load

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const maxWaiters = 4
			start := func(priority int) <-chan error {
				result := make(chan error, 1)
				go func() {
					_, err := wl.waitForConn(ctx, nil, nil, maxWaiters, priority, false)
					result <- err
				}()
				return result
			}
			enqueue := func(priority, depth int) <-chan error {
				result := start(priority)
				require.Eventually(t, func() bool { return wl.numWaiting() == depth }, 30*time.Second, time.Millisecond)
				return result
			}
			protected := enqueue(loadshed.PriorityUndroppable, 1)
			important := enqueue(10, 2)
			oldestLow := enqueue(70, 3)
			nextLow := enqueue(70, 4)

			pressure.Store(true)
			require.ErrorIs(t, <-start(80), ErrPoolMemoryPressure)
			assert.False(t, wl.transitioning.Load())
			canceled, cancelArrival := context.WithCancel(ctx)
			cancelArrival()
			_, err := wl.waitForConn(canceled, nil, nil, maxWaiters, 1, false)
			require.ErrorIs(t, err, context.Canceled)
			replacement := start(70)
			require.ErrorIs(t, <-oldestLow, ErrPoolMemoryPressure)
			assert.False(t, wl.transitioning.Load())
			assert.Equal(t, maxWaiters, wl.numWaiting())

			conn := &Pooled[*TestConn]{Conn: &TestConn{}}
			require.True(t, wl.tryReturnConn(conn))
			require.NoError(t, <-protected)
			require.True(t, wl.tryReturnConn(conn))
			require.NoError(t, <-important)

			for _, result := range []<-chan error{nextLow, replacement} {
				require.True(t, wl.tryReturnConn(conn))
				require.NoError(t, <-result)
			}
			require.Zero(t, wl.numWaiting())

			pressure.Store(false)
			undroppable := loadshed.PriorityUndroppable
			oldestZero := enqueue(undroppable, 1)
			remaining := make([]<-chan error, 0, maxWaiters)
			for depth := 2; depth <= maxWaiters; depth++ {
				remaining = append(remaining, enqueue(undroppable, depth))
			}
			pressure.Store(true)
			require.ErrorIs(t, <-start(1), ErrPoolMemoryPressure)
			require.Equal(t, maxWaiters, wl.numWaiting())
			remaining = append(remaining, start(undroppable))
			require.ErrorIs(t, <-oldestZero, ErrPoolMemoryPressure)
			require.Equal(t, maxWaiters, wl.numWaiting())

			cancel()
			for _, result := range remaining {
				assert.ErrorIs(t, <-result, context.Canceled)
			}
			assert.Zero(t, wl.numWaiting())
			for _, priority := range []int{70, loadshed.PriorityUndroppable} {
				arrival, cancelArrival := context.WithTimeout(t.Context(), time.Second)
				_, err := wl.waitForConn(arrival, nil, nil, maxWaiters, priority, false)
				cancelArrival()
				assert.ErrorIs(t, err, ErrPoolMemoryPressure)
			}
		})
	}
}

func TestWaitlistPressureKeepsHandoffGuardDuringReplacement(t *testing.T) {
	var wl waitlist[*TestConn]
	var pressure, guarded atomic.Bool
	wl.init("ConnPool", testPoolConfig{
		initialInterval: time.Hour,
		minDropDelay:    time.Hour,
		onMinDropDelay: func() {
			if pressure.Load() {
				guarded.Store(wl.transitioning.Load())
			}
		},
	})
	wl.memoryPressure = pressure.Load
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	oldest := make(chan error, 1)
	go func() {
		_, err := wl.waitForConn(ctx, nil, nil, 0, 70, false)
		oldest <- err
	}()
	require.Eventually(t, func() bool { return wl.numWaiting() == 1 }, time.Second, time.Millisecond)
	pressure.Store(true)
	replacement := make(chan error, 1)
	go func() {
		_, err := wl.waitForConn(ctx, nil, nil, 0, 70, false)
		replacement <- err
	}()
	require.ErrorIs(t, <-oldest, ErrPoolMemoryPressure)
	assert.True(t, guarded.Load())
	assert.False(t, wl.transitioning.Load())
	require.True(t, wl.tryReturnConn(&Pooled[*TestConn]{Conn: &TestConn{}}))
	require.NoError(t, <-replacement)
}

func TestWaitlistPressurePreservesPriorityAcrossModeChanges(t *testing.T) {
	for _, initialMode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow} {
		t.Run(string(initialMode), func(t *testing.T) {
			config := newMutableTestPoolConfig(initialMode)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)
			var pressure atomic.Bool
			wl.memoryPressure = pressure.Load

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			start := func(priority int) <-chan error {
				result := make(chan error, 1)
				go func() {
					_, err := wl.waitForConn(ctx, nil, nil, 0, priority, false)
					result <- err
				}()
				return result
			}
			high := start(1)
			require.Eventually(t, func() bool { return wl.numWaiting() == 1 }, 30*time.Second, time.Millisecond)
			low := start(100)
			require.Eventually(t, func() bool { return wl.numWaiting() == 2 }, 30*time.Second, time.Millisecond)

			config.setMode(loadshed.ModeOff)
			require.Equal(t, 2, wl.maybeStarvingCount())
			config.setMode(loadshed.ModeShadow)
			pressure.Store(true)
			replacement := start(50)
			select {
			case err := <-low:
				require.ErrorIs(t, err, ErrPoolMemoryPressure)
			case err := <-replacement:
				t.Fatalf("priority 50 must replace migrated priority 100: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			conn := &Pooled[*TestConn]{Conn: &TestConn{}}
			require.True(t, wl.tryReturnConn(conn))
			require.NoError(t, <-high)
			require.True(t, wl.tryReturnConn(conn))
			require.NoError(t, <-replacement)
		})
	}
}

func TestWaitlistWaiterCap(t *testing.T) {
	wl := waitlist[*TestConn]{}
	wl.init("ConnPool", newMutableTestPoolConfig(loadshed.ModeOff))
	wl.memoryPressure = func() bool { return true }

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const maxWaiters = 3

	errs := make(chan error, maxWaiters)
	for i := 1; i <= maxWaiters; i++ {
		go func() {
			_, err := wl.waitForConn(ctx, nil, nil, maxWaiters, 70, false)
			errs <- err
		}()

		require.Eventually(t, func() bool {
			return wl.numWaiting() == i || len(errs) != 0
		}, time.Second, time.Millisecond)
		if len(errs) != 0 {
			require.NoError(t, <-errs, "off mode rejected a waiter below the count cap")
		}
		require.Equal(t, i, wl.numWaiting())
	}

	_, err := wl.waitForConn(ctx, nil, nil, maxWaiters, 70, false)
	assert.ErrorIs(t, err, ErrPoolWaiterCapReached)
	assert.Equal(t, maxWaiters, wl.numWaiting())

	cancel()
	for range maxWaiters {
		assert.ErrorIs(t, <-errs, context.Canceled)
	}
}

func TestWaitlistWaiterCapDisabledInSnakeModes(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			config := newMutableTestPoolConfig(loadshed.ModeOff)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)
			wl.memoryPressure = func() bool { return false }

			var capReachedCount atomic.Int32
			wl.onWaiterCapReached = func() { capReachedCount.Add(1) }
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			const maxWaiters = 1
			errs := make(chan error, 2)
			enqueue := func(want int) {
				go func() {
					_, err := wl.waitForConn(ctx, nil, nil, maxWaiters, loadshed.PriorityUndroppable, false)
					errs <- err
				}()
				require.Eventually(t, func() bool {
					return wl.numWaiting() == want || len(errs) != 0
				}, 30*time.Second, time.Millisecond)
				require.Equal(t, want, wl.numWaiting())
			}

			enqueue(1)
			config.setMode(mode)
			enqueue(2)
			assert.Zero(t, capReachedCount.Load())

			config.setMode(loadshed.ModeOff)
			probe, stop := context.WithTimeout(ctx, 30*time.Second)
			defer stop()
			_, err := wl.waitForConn(probe, nil, nil, maxWaiters, loadshed.PriorityUndroppable, false)
			assert.ErrorIs(t, err, ErrPoolWaiterCapReached)
			assert.Equal(t, int32(1), capReachedCount.Load())
			assert.Equal(t, 2, wl.numWaiting())

			cancel()
			for range 2 {
				assert.ErrorIs(t, <-errs, context.Canceled)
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
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, loadshed.PriorityUndroppable, false)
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
	assert.Len(t, exporter.gauge.Counts(), 18)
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
			_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, 100, false)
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
	synctest.Test(t, func(t *testing.T) {
		type result struct {
			priority int
			err      error
		}

		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", testPoolConfig{initialInterval: time.Second})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan result, 7)
		for _, priority := range []int{0, 20, 40, 60, 70, 80, 100} {
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, priority, false)
				results <- result{priority: priority, err: err}
			}()
		}
		synctest.Wait()
		require.Equal(t, 7, wl.numWaiting())

		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		dropped := make([]int, 0, 2)
		for range 2 {
			select {
			case result := <-results:
				require.ErrorIs(t, result.err, ErrPoolLoadShed)
				dropped = append(dropped, result.priority)
			case <-deadline.C:
				t.Fatal("timed out waiting for Snake to shed two waiters")
			}
		}
		require.ElementsMatch(t, []int{80, 100}, dropped)

		cancel()
		synctest.Wait()
		require.Len(t, results, 5)
		for range 5 {
			result := <-results
			assert.ErrorIs(t, result.err, context.Canceled, "priority %d", result.priority)
		}
		assert.Zero(t, wl.numWaiting())
	})
}

func TestWaitlistDropTimerAndCancellationRace(t *testing.T) {
	for range 50 {
		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", testPoolConfig{minDropDelay: time.Second})

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 8)
		for range 8 {
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, 100, false)
				errs <- err
			}()
		}
		require.Eventually(t, func() bool {
			return wl.numWaiting() == 8
		}, time.Second, time.Millisecond)

		time.Sleep(2 * time.Millisecond)
		var race sync.WaitGroup
		race.Add(2)
		go func() {
			defer race.Done()
			cancel()
		}()
		go func() {
			defer race.Done()
			wl.runDropTimer()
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
			_, err := wl.waitForConn(t.Context(), nil, poolClose, 0, 0, false)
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

func TestWaitlistModeSnapshot(t *testing.T) {
	for _, timer := range []struct {
		name string
		run  func(*waitlist[*TestConn])
	}{
		{"drop", (*waitlist[*TestConn]).runDropTimer},
		{"shadow", (*waitlist[*TestConn]).runShadowTimer},
	} {
		t.Run(timer.name, func(t *testing.T) {
			desired := loadshed.ModeOff
			reads := 0
			config := testPoolConfig{mode: func() loadshed.Mode {
				reads++
				mode := desired
				if mode == loadshed.ModeShadow {
					desired = loadshed.ModeOff
				}
				return mode
			}}
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)
			wl.list.PushBack(waiter[*TestConn]{})

			desired = loadshed.ModeShadow
			reads = 0
			timer.run(&wl)
			assert.Equal(t, 1, reads)
			assert.Equal(t, loadshed.ModeShadow, wl.activeMode)
			assert.Equal(t, 1, wl.snake.Len())
			assert.Zero(t, wl.list.Len())

			reads = 0
			timer.run(&wl)
			assert.Equal(t, 1, reads)
			assert.Equal(t, loadshed.ModeOff, wl.activeMode)
			assert.Zero(t, wl.snake.Len())
			assert.Equal(t, 1, wl.list.Len())
		})
	}
}

func TestWaitlistLeavingShadowCensorsBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mode := loadshed.ModeShadow
		wl := waitlist[*TestConn]{}
		wl.init("ConnPool", testPoolConfig{mode: func() loadshed.Mode { return mode }})
		exporter := &fakeWaitlistStatsExporter{}
		loadshed.PublishStats(exporter, "", wl.snake)
		require.NotNil(t, exporter.shadowCensored)

		wl.mu.Lock()
		_, dropped := wl.snake.Enqueue(&list.Element[waiter[*TestConn]]{}, 50)
		wl.mu.Unlock()
		require.Empty(t, dropped)
		require.Zero(t, exporter.shadowCensored())

		mode = loadshed.ModeOff
		assert.Equal(t, 1, wl.maybeStarvingCount())
		assert.EqualValues(t, 1, exporter.shadowCensored())
	})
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
		to   loadshed.Mode
	}{
		{name: "legacy to snake", from: loadshed.ModeOff, to: loadshed.ModeShadow},
		{name: "snake to legacy", from: loadshed.ModeShadow, to: loadshed.ModeOff},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := newMutableTestPoolConfig(tt.from)
			wl := waitlist[*TestConn]{}
			wl.init("ConnPool", config)

			ctx, cancel := context.WithCancel(t.Context())
			errs := make(chan error, 1)
			go func() {
				_, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, 0, false)
				errs <- err
			}()

			require.Eventually(t, func() bool {
				return wl.numWaiting() == 1
			}, 30*time.Second, time.Millisecond)

			config.setMode(tt.to)
			cancel()
			assert.ErrorIs(t, <-errs, context.Canceled)
			assert.Zero(t, wl.numWaiting())
			assert.Zero(t, wl.list.Len())
			assert.Zero(t, wl.snake.Len())
		})
	}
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
			conn, err := wl.waitForConn(ctx, nil, make(chan struct{}), 0, 0, false)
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
			_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, 0, true)
			errs <- err
		}()

		assert.Eventually(t, func() bool {
			return wl.numWaiting() == i
		}, 30*time.Second, 5*time.Millisecond)
	}

	go func() {
		_, err := wl.waitForConn(t.Context(), nil, poolClose, maxWaiters, 0, true)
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
