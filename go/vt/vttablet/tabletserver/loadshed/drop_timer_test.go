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

package loadshed

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// defaultTimingCoDelConfig matches the tablet defaults: a 5ms target, an
// interval ratio of 20 (100ms interval) and a 100ms minimum drop delay.
func defaultTimingCoDelConfig() CoDelConfig {
	const (
		target       = 5 * time.Millisecond
		interval     = 20 * target
		minDropDelay = 100 * time.Millisecond
	)
	return CoDelConfig{
		IntervalNs:        func() int64 { return interval.Nanoseconds() },
		InitialIntervalNs: func() int64 { return interval.Nanoseconds() },
		TargetNs:          func() int64 { return target.Nanoseconds() },
		InitialTargetNs:   func() int64 { return target.Nanoseconds() },
		Exponent:          func() float64 { return 1 },
		MinDropDelayNs:    func() int64 { return minDropDelay.Nanoseconds() },
	}
}

// newFakeClockSnake returns an enabled Snake driven by a fake clock. It arms no
// real timers; tests fire the drop timer by calling LockedDropTimerFired.
func newFakeClockSnake(mode func() Mode) (*Snake[int], *testClock) {
	clock := newTestClock()
	s := NewSnake[int](SnakeConfig{CoDel: defaultTimingCoDelConfig(), Mode: mode})
	s.clockFunc = clock.nowFunc
	s.q.nowNs = clock.nowFunc
	return s, clock
}

func enabledMode() Mode { return ModeEnabled }

// droppablePriority is used for every droppable request in these tests; the
// timer behavior under test does not depend on priority.
const droppablePriority = 100

// assertDropTimerInvariant checks that an active episode with work left
// always has a drop timer armed.
func assertDropTimerInvariant(t *testing.T, s *Snake[int], msgAndArgs ...any) {
	t.Helper()
	if s.q.dropNextNs != 0 && (s.q.droppableLen > 0 || s.q.count > 1) {
		require.True(t, s.dropTimerArmed, msgAndArgs...)
	}
}

// fireDueDropTimer advances the clock to the armed timer's deadline and fires
// it, as the real timer would.
func fireDueDropTimer(t *testing.T, s *Snake[int], clock *testClock) []int {
	t.Helper()
	require.True(t, s.dropTimerArmed, "no drop timer armed")
	clock.now = max(clock.now, s.dropTimerExpectedNs)
	return s.LockedDropTimerFired(s.dropTimerGen)
}

// Two bursts less than one interval apart move dropNextNs past the armed
// timer. The early fire must re-arm the timer, and later fires must keep
// shedding a backlog that nothing else drives.
func TestSnakeDropTimerReArmsAfterEarlyFire(t *testing.T) {
	s, clock := newFakeClockSnake(enabledMode)
	ms := int64(time.Millisecond)

	s.Enqueue(-1, droppablePriority, "")
	require.True(t, s.dropTimerArmed)
	firstGen := s.dropTimerGen
	assert.Equal(t, 100*ms, s.dropTimerExpectedNs)

	clock.now = 40 * ms
	s.Dequeue()

	// The second burst re-seeds dropNextNs to 160ms; the armed timer still
	// fires at 100ms.
	clock.now = 60 * ms
	for i := range 30 {
		_, dropped := s.Enqueue(i, droppablePriority, "")
		require.Empty(t, dropped)
	}
	assert.Equal(t, 160*ms, s.q.dropNextNs)
	assert.Equal(t, firstGen, s.dropTimerGen, "a later deadline keeps the armed timer")

	clock.now = 100 * ms
	assert.Empty(t, s.LockedDropTimerFired(firstGen), "early fire must not shed")
	require.True(t, s.dropTimerArmed, "early fire must re-arm the timer")
	assert.NotEqual(t, firstGen, s.dropTimerGen)

	// Nothing but the timer runs from here on.
	shed := 0
	for fires := 0; s.q.droppableLen > keepDroppableFloor; fires++ {
		require.Less(t, fires, 10, "backlog not shed by the timer; %d droppable left", s.q.droppableLen)
		shed += len(fireDueDropTimer(t, s, clock))
		assertDropTimerInvariant(t, s)
	}
	assert.Equal(t, 30-keepDroppableFloor, shed)
	assert.LessOrEqual(t, clock.now, 600*ms, "backlog should reach the floor within a few intervals")
}

// Stop cannot cancel a callback that is already waiting for the owner's mutex.
// Such a stale callback must not consume the timer armed after it, whether it
// runs before or after that timer is due.
func TestSnakeStaleDropTimerCallbackIsNoOp(t *testing.T) {
	ms := int64(time.Millisecond)
	for _, staleAt := range []int64{ms, 150 * ms} {
		s, clock := newFakeClockSnake(enabledMode)
		for i := range 10 {
			s.Enqueue(i, droppablePriority, "")
		}
		staleGen := s.dropTimerGen

		// The owner stops the timer (mode flip) and arms a new one while the old
		// callback is still in flight.
		s.q.lockedDisable()
		require.False(t, s.dropTimerArmed)
		s.q.lockedEnable()
		require.True(t, s.dropTimerArmed)
		require.NotEqual(t, staleGen, s.dropTimerGen)
		freshGen, freshDue := s.dropTimerGen, s.dropTimerExpectedNs

		clock.now = staleAt
		assert.Empty(t, s.LockedDropTimerFired(staleGen), "stale callback must not shed")
		assert.True(t, s.dropTimerArmed, "stale callback must not consume the fresh timer")
		assert.Equal(t, freshGen, s.dropTimerGen)

		clock.now = max(clock.now, freshDue)
		assert.NotEmpty(t, s.LockedDropTimerFired(freshGen), "fresh timer must still fire")
		assertDropTimerInvariant(t, s)
	}
}

// A request for an earlier deadline replaces the armed timer; the replaced
// timer's callback is then stale.
func TestSnakeDropTimerReplacedByEarlierDeadline(t *testing.T) {
	s, clock := newFakeClockSnake(enabledMode)
	ms := int64(time.Millisecond)

	s.lockedScheduleDropTimer(100 * ms)
	lateGen := s.dropTimerGen
	s.lockedScheduleDropTimer(200 * ms)
	assert.Equal(t, lateGen, s.dropTimerGen, "a later deadline keeps the armed timer")
	assert.Equal(t, 100*ms, s.dropTimerExpectedNs)

	s.lockedScheduleDropTimer(10 * ms)
	assert.NotEqual(t, lateGen, s.dropTimerGen, "an earlier deadline replaces the armed timer")
	assert.Equal(t, 10*ms, s.dropTimerExpectedNs)

	clock.now = 100 * ms
	s.LockedDropTimerFired(lateGen)
	assert.True(t, s.dropTimerArmed, "the replaced timer's callback is stale")
}

// Random arrivals, departures, cancellations, mode flips, timer fires and
// stale callbacks must never leave an active episode without a drop timer.
func TestSnakeDropTimerInvariantRandomized(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 0))
		mode := ModeEnabled
		s, clock := newFakeClockSnake(func() Mode { return mode })
		var live []*Request[int]
		var staleGens []uint64

		for step := range 2000 {
			switch op := rng.IntN(100); {
			case op < 30:
				req, _ := s.Enqueue(step, droppablePriority, "")
				live = append(live, req)
			case op < 35:
				req, _ := s.EnqueueExisting(step, PriorityUndroppable)
				live = append(live, req)
			case op < 55:
				s.Dequeue()
			case op < 65:
				if len(live) > 0 {
					s.Cancel(live[rng.IntN(len(live))])
				}
			case op < 70:
				if mode == ModeEnabled {
					mode = ModeShadow
				} else {
					mode = ModeEnabled
				}
				// Any Snake operation applies the mode change.
				s.Dequeue()
			case op < 85:
				if s.dropTimerArmed {
					staleGens = append(staleGens, s.dropTimerGen)
					fireDueDropTimer(t, s, clock)
				}
			case op < 90:
				if len(staleGens) > 0 {
					gen := staleGens[rng.IntN(len(staleGens))]
					armed, current := s.dropTimerArmed, s.dropTimerGen
					if gen != current {
						assert.Empty(t, s.LockedDropTimerFired(gen))
						assert.Equal(t, armed, s.dropTimerArmed, "seed %d step %d: stale callback changed the timer", seed, step)
					}
				}
			default:
				clock.advance(rng.Int64N(int64(150 * time.Millisecond)))
			}
			assertDropTimerInvariant(t, s, "seed %d step %d", seed, step)
		}

		// With arrivals stopped, the timer alone sheds the backlog to the floor.
		mode = ModeEnabled
		s.Dequeue()
		for fires := 0; s.q.droppableLen > keepDroppableFloor; fires++ {
			require.Less(t, fires, 100, "seed %d: timer stopped shedding with %d droppable", seed, s.q.droppableLen)
			fireDueDropTimer(t, s, clock)
			assertDropTimerInvariant(t, s, "seed %d drain", seed)
		}
	}
}

// countingCoDelConfig wraps the default timing and counts interval lookups,
// one per control-law step.
func countingCoDelConfig(steps *int) CoDelConfig {
	cfg := defaultTimingCoDelConfig()
	interval, initialInterval := cfg.IntervalNs, cfg.InitialIntervalNs
	cfg.IntervalNs = func() int64 { *steps++; return interval() }
	cfg.InitialIntervalNs = func() int64 { *steps++; return initialInterval() }
	return cfg
}

// After an episode ends with the droppable queue empty, a long idle period
// must not make the next droppable enqueue replay every elapsed interval.
func TestSnakeEnqueueAfterLongIdleIsConstantWork(t *testing.T) {
	ms := int64(time.Millisecond)
	const idle = 24 * time.Hour

	t.Run("after micro-bursts", func(t *testing.T) {
		var steps int
		clock := newTestClock()
		s := NewSnake[int](SnakeConfig{CoDel: countingCoDelConfig(&steps), Mode: enabledMode})
		s.clockFunc = clock.nowFunc
		s.q.nowNs = clock.nowFunc

		s.Enqueue(0, droppablePriority, "")
		gen := s.dropTimerGen
		clock.now = 40 * ms
		s.Dequeue()
		clock.now = 60 * ms
		s.Enqueue(1, droppablePriority, "")
		clock.now = 70 * ms
		s.Dequeue()
		clock.now = 100 * ms
		s.LockedDropTimerFired(gen)
		assert.Zero(t, s.q.dropNextNs, "an idle episode must not leave dropNextNs behind")
		assert.Equal(t, 1, s.q.count)
		assert.False(t, s.q.dropping)

		clock.advance(idle.Nanoseconds())
		steps = 0
		s.Enqueue(2, droppablePriority, "")
		assert.LessOrEqual(t, steps, 4, "first enqueue after %v idle", idle)
		assert.Equal(t, clock.now+100*ms, s.q.dropNextNs)
	})

	t.Run("stale deadline at count 1", func(t *testing.T) {
		var steps int
		clock := newTestClock()
		q, _ := newTestQueue(countingCoDelConfig(&steps), clock)
		q.dropNextNs = 160 * ms
		clock.advance(idle.Nanoseconds())
		steps = 0
		testEnqueue(q, droppablePriority)
		assert.LessOrEqual(t, steps, 4, "first enqueue after %v idle", idle)
		assert.Equal(t, 1, q.count)
		assert.Equal(t, clock.now+100*ms, q.dropNextNs)
	})

	t.Run("easing never ran", func(t *testing.T) {
		// count > 1 with no timer fires at all (for example a starved timer
		// goroutine). Catching up is bounded by count, not by the idle time.
		var steps int
		clock := newTestClock()
		q, _ := newTestQueue(countingCoDelConfig(&steps), clock)
		const count = 50
		q.count = count
		q.dropNextNs = 160 * ms
		clock.advance(idle.Nanoseconds())
		steps = 0
		testEnqueue(q, droppablePriority)
		assert.LessOrEqual(t, steps, count+4, "first enqueue after %v idle", idle)
		assert.Equal(t, 1, q.count, "a long idle period fully relaxes the controller")
		assert.Equal(t, clock.now+100*ms, q.dropNextNs)
	})
}

// The episode ends as soon as the last droppable request leaves a relaxed
// queue, whichever way it leaves.
func TestSnakeRelaxedEpisodeEndsWhenDroppableQueueEmpties(t *testing.T) {
	for _, leave := range []struct {
		name string
		fn   func(*Snake[int], *Request[int])
	}{
		{name: "dequeue", fn: func(s *Snake[int], _ *Request[int]) { s.Dequeue() }},
		{name: "cancel", fn: func(s *Snake[int], req *Request[int]) { s.Cancel(req) }},
	} {
		t.Run(leave.name, func(t *testing.T) {
			s, clock := newFakeClockSnake(enabledMode)
			req, _ := s.Enqueue(0, droppablePriority, "")
			// An undroppable waiter stays queued; only the droppable queue empties.
			s.EnqueueExisting(-1, PriorityUndroppable)
			require.NotZero(t, s.q.dropNextNs)
			clock.advance(int64(time.Millisecond))
			leave.fn(s, req)
			assert.Equal(t, 1, s.Len())
			assert.Zero(t, s.q.droppableLen)
			assert.Zero(t, s.q.dropNextNs)
			assert.Equal(t, 1, s.q.count)
			assert.False(t, s.q.dropping)
		})
	}

	// While easing (count > 1) the episode stays active so the timer can
	// keep relaxing count.
	s, _ := newFakeClockSnake(enabledMode)
	req, _ := s.Enqueue(0, droppablePriority, "")
	s.q.count = 5
	s.Cancel(req)
	assert.NotZero(t, s.q.dropNextNs)
	assert.True(t, s.dropTimerArmed)
}

type stallShedResult struct {
	timeToFloor     time.Duration
	fires           int
	maxDropsPerCall int
	// maxCallTime is the longest wall time of one fire, i.e. the owner's
	// mutex hold time in production.
	maxCallTime time.Duration
}

// shedStalledBacklog queues backlog droppable requests at once and then lets
// only the drop timer run, firing it exactly when due, until the backlog is
// down to the floor.
func shedStalledBacklog(t *testing.T, backlog, maxDrops int) stallShedResult {
	t.Helper()
	s, clock := newFakeClockSnake(enabledMode)
	s.maxDropsPerAdvance = maxDrops
	for i := range backlog {
		_, dropped := s.Enqueue(i, droppablePriority, "")
		require.Empty(t, dropped)
	}
	var res stallShedResult
	for s.q.droppableLen > keepDroppableFloor {
		require.Less(t, res.fires, 10_000, "timer stopped shedding with %d droppable", s.q.droppableLen)
		start := time.Now()
		dropped := fireDueDropTimer(t, s, clock)
		res.maxCallTime = max(res.maxCallTime, time.Since(start))
		res.fires++
		res.maxDropsPerCall = max(res.maxDropsPerCall, len(dropped))
		if maxDrops >= 0 {
			require.LessOrEqual(t, len(dropped), maxDrops)
		}
		if len(dropped) == maxDrops && s.q.droppableLen > keepDroppableFloor && clock.now >= s.q.dropNextNs {
			// Drops are still due: a short continuation must be armed, not one
			// that waits for the minimum drop delay.
			require.True(t, s.dropTimerArmed, "timer not re-armed with drops still due")
			require.Equal(t, clock.now+dropContinuationDelayNs, s.dropTimerExpectedNs)
		}
		assertDropTimerInvariant(t, s)
	}
	res.timeToFloor = time.Duration(clock.now)
	return res
}

// In a stall, a large backlog becomes due for tens of thousands of drops at
// once. Each call must shed at most maxDropsPerAdvance, and the backlog must
// still reach the floor about as fast as without the cap.
func TestSnakeDropsPerCallAreCapped(t *testing.T) {
	const backlog = 50_000
	uncapped := shedStalledBacklog(t, backlog, -1)
	capped := shedStalledBacklog(t, backlog, maxDropsPerAdvance)
	t.Logf("uncapped: %+v", uncapped)
	t.Logf("capped:   %+v", capped)

	require.Greater(t, uncapped.maxDropsPerCall, 10*maxDropsPerAdvance, "scenario must exceed the cap without it")
	assert.LessOrEqual(t, capped.maxDropsPerCall, maxDropsPerAdvance)
	assert.LessOrEqual(t, capped.timeToFloor, 2*uncapped.timeToFloor)
}

// The synchronous enqueue and dequeue paths are capped too.
func TestSnakeSynchronousDropsAreCapped(t *testing.T) {
	s, clock := newFakeClockSnake(enabledMode)
	for i := range 50_000 {
		s.Enqueue(i, droppablePriority, "")
	}
	// Let the control law ramp with the timer, then skip far ahead so a huge
	// number of drops is due at the next call.
	for range 8 {
		fireDueDropTimer(t, s, clock)
	}
	clock.advance(int64(5 * time.Second))

	_, dropped := s.Enqueue(-1, droppablePriority, "")
	assert.Len(t, dropped, maxDropsPerAdvance)
	assert.True(t, s.dropTimerArmed)
	assert.LessOrEqual(t, s.dropTimerExpectedNs, clock.now+dropContinuationDelayNs, "a continuation must be due shortly")
	_, _, dropped = s.Dequeue()
	assert.Len(t, dropped, maxDropsPerAdvance)
}

// realTimerStall sheds a stalled backlog with real drop timers at default
// timing and reports how long the backlog took to reach the floor.
func realTimerStall(t *testing.T, backlog, maxDrops int) (time.Duration, int64) {
	t.Helper()
	var (
		mu         sync.Mutex
		maxPerFire atomic.Int64
		s          *Snake[int]
	)
	s = NewSnake[int](SnakeConfig{
		CoDel: defaultTimingCoDelConfig(),
		Mode:  enabledMode,
		DropTimerFired: func(generation uint64) {
			mu.Lock()
			dropped := s.LockedDropTimerFired(generation)
			mu.Unlock()
			if n := int64(len(dropped)); n > maxPerFire.Load() {
				maxPerFire.Store(n)
			}
		},
	})
	mu.Lock()
	s.maxDropsPerAdvance = maxDrops
	for i := range backlog {
		s.Enqueue(i, droppablePriority, "")
	}
	mu.Unlock()
	start := time.Now()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return s.q.droppableLen <= keepDroppableFloor
	}, 30*time.Second, time.Millisecond)
	elapsed := time.Since(start)

	// Stop the timer chain before returning.
	mu.Lock()
	s.q.lockedDisable()
	mu.Unlock()
	return elapsed, maxPerFire.Load()
}

// With real timers, the continuation fires keep a capped shed about as fast as
// an uncapped one.
func TestSnakeCappedSheddingKeepsPaceWithRealTimers(t *testing.T) {
	const backlog = 50_000
	uncapped, uncappedMax := realTimerStall(t, backlog, -1)
	capped, cappedMax := realTimerStall(t, backlog, maxDropsPerAdvance)
	t.Logf("uncapped: %v (max %d drops per fire); capped: %v (max %d drops per fire)", uncapped, uncappedMax, capped, cappedMax)

	assert.Greater(t, uncappedMax, int64(maxDropsPerAdvance))
	assert.LessOrEqual(t, cappedMax, int64(maxDropsPerAdvance))
	assert.LessOrEqual(t, capped, 2*uncapped)
}
