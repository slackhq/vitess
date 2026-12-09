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

	s.Enqueue(-1)
	require.True(t, s.dropTimerArmed)
	firstGen := s.dropTimerGen
	assert.Equal(t, 100*ms, s.dropTimerExpectedNs)

	clock.now = 40 * ms
	s.Dequeue()

	// The second burst re-seeds dropNextNs to 160ms; the armed timer still
	// fires at 100ms.
	clock.now = 60 * ms
	for i := range 30 {
		_, dropped := s.Enqueue(i)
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
			s.Enqueue(i)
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
				req, _ := s.Enqueue(step)
				live = append(live, req)
			case op < 35:
				req, _ := s.EnqueueExisting(step)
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
