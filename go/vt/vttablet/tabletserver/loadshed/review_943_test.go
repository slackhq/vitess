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

package loadshed

// Review tests for slackhq/vitess#943. Run with:
//
//	go test -tags=review943 -count=1 -run=Review943 -v ./go/vt/vttablet/tabletserver/loadshed/
//
// Add -race for the correctness tests; leave it off when reading the timings.
//
// TestReview943_Bug_*  assert an invariant the review expects to hold; a failure is the proof.
// TestReview943_Char_* characterize behavior and log measurements; they pass.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// review943ProdLikeCoDel mirrors tabletenv.LoadshedConfig.CoDelConfig() for the
// oltp-read defaults: target 5ms, interval-ratio 20, exponent 1, min drop delay 100ms.
func review943ProdLikeCoDel(target, interval time.Duration) CoDelConfig {
	return CoDelConfig{
		IntervalNs:        func() int64 { return interval.Nanoseconds() },
		InitialIntervalNs: func() int64 { return interval.Nanoseconds() },
		TargetNs:          func() int64 { return target.Nanoseconds() },
		InitialTargetNs:   func() int64 { return target.Nanoseconds() },
		Exponent:          func() float64 { return 1 },
		MinDropDelayNs:    func() int64 { return (100 * time.Millisecond).Nanoseconds() },
	}
}

func review943Snake(mode *Mode, codel CoDelConfig) (*Snake[int], *testClock) {
	clock := newTestClock()
	clock.advance(time.Second.Nanoseconds())
	// DropTimerFired is nil, so only the armed flag is tracked and the test plays the timer.
	s := NewSnake[int](SnakeConfig{CoDel: codel, Mode: func() Mode { return *mode }})
	s.clockFunc = clock.nowFunc
	s.q.nowNs = clock.nowFunc
	return s, clock
}

// Control: when the timer callback runs before anything else, it drops and re-arms itself.
func TestReview943_Char_BackstopTimerRearmsWhenCallbackRunsFirst(t *testing.T) {
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	for i := range 12 {
		s.Enqueue(i)
	}
	require.True(t, s.dropTimerArmed)

	clock.advance(s.q.dropNextNs - clock.now + time.Millisecond.Nanoseconds())
	dropped := s.LockedDropTimerFired()

	require.Len(t, dropped, 1)
	assert.True(t, s.dropTimerArmed, "timer re-arms after a drop")
}

// The backstop timer expires, but an arrival or a connection return takes the pool
// mutex before the timer callback does. That operation advances dropNextNs and tries to
// re-arm, which is a no-op because dropTimerArmed is still true. The callback then
// clears dropTimerArmed and returns early (now < dropNextNs) without re-arming.
func TestReview943_Bug_BackstopTimerLostWhenDequeueBeatsTimerCallback(t *testing.T) {
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	for i := range 12 {
		s.Enqueue(i)
	}
	require.True(t, s.dropTimerArmed)

	// The timer has expired; its callback is waiting for the mutex.
	clock.advance(s.q.dropNextNs - clock.now + time.Millisecond.Nanoseconds())

	// A connection return wins the mutex.
	_, ok, dropped := s.Dequeue()
	require.True(t, ok)
	require.Len(t, dropped, 1, "the dequeue path sheds the due request")
	require.Greater(t, s.q.dropNextNs, clock.now, "the next drop is scheduled in the future")

	// Now the timer callback runs.
	dropped = s.LockedDropTimerFired()
	require.Empty(t, dropped)

	require.Greater(t, s.q.droppableLen, keepDroppableFloor)
	require.True(t, s.q.dropping)
	t.Logf("droppable=%d dropping=%v count=%d dropNextIn=%v timerArmed=%v",
		s.q.droppableLen, s.q.dropping, s.q.count, time.Duration(s.q.dropNextNs-clock.now), s.dropTimerArmed)
	assert.True(t, s.dropTimerArmed,
		"an episode is active with %d droppable waiters, but no backstop timer is armed: nothing sheds them until the next enqueue or dequeue",
		s.q.droppableLen)
}

// Same as above with an enqueue winning the mutex instead of a dequeue.
func TestReview943_Bug_BackstopTimerLostWhenEnqueueBeatsTimerCallback(t *testing.T) {
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	for i := range 12 {
		s.Enqueue(i)
	}
	clock.advance(s.q.dropNextNs - clock.now + time.Millisecond.Nanoseconds())

	_, dropped := s.Enqueue(99)
	require.Len(t, dropped, 1)
	require.Empty(t, s.LockedDropTimerFired())

	require.Greater(t, s.q.droppableLen, keepDroppableFloor)
	assert.True(t, s.dropTimerArmed, "no backstop timer armed with %d droppable waiters", s.q.droppableLen)
}

// No race is needed. The timer is armed for max(dropNextNs-now, 100ms), while drops are
// paced at interval/count. Once interval/count is under 100ms, any arrival or connection
// return that sheds a due request moves dropNextNs past the pending timer's fire time.
// That timer then fires on schedule, finds nothing due, and does not re-arm.
func TestReview943_Bug_BackstopTimerLostWithoutAnyRace(t *testing.T) {
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	start := clock.now
	at := func(d time.Duration) { clock.advance(start + d.Nanoseconds() - clock.now) }

	for i := range 12 {
		s.Enqueue(i)
	}

	// 100ms: the timer fires on time, sheds one, and re-arms for 200ms (dropNextNs is 150ms,
	// but the minimum timer delay is 100ms).
	at(100 * time.Millisecond)
	require.Len(t, s.LockedDropTimerFired(), 1)
	require.True(t, s.dropTimerArmed)
	require.Equal(t, start+(200*time.Millisecond).Nanoseconds(), s.dropTimerExpectedNs)

	// 160ms and 190ms: two arrivals. Each sheds the request that is due.
	at(160 * time.Millisecond)
	_, dropped := s.Enqueue(100)
	require.Len(t, dropped, 1)
	at(190 * time.Millisecond)
	_, dropped = s.Enqueue(101)
	require.Len(t, dropped, 1)
	require.Greater(t, s.q.dropNextNs, s.dropTimerExpectedNs, "dropNextNs is now past the pending timer")

	// 200ms: the timer fires exactly as scheduled.
	at(200 * time.Millisecond)
	require.Empty(t, s.LockedDropTimerFired())

	// Arrivals and returns stop here (a stalled backend). Nothing sheds the queue.
	require.True(t, s.q.dropping)
	require.Greater(t, s.q.droppableLen, keepDroppableFloor)
	t.Logf("after the 200ms fire: droppable=%d count=%d dropNextIn=%v timerArmed=%v",
		s.q.droppableLen, s.q.count, time.Duration(s.q.dropNextNs-clock.now), s.dropTimerArmed)
	assert.True(t, s.dropTimerArmed,
		"dropping with %d droppable waiters and no backstop timer: they stay queued until the next arrival or connection return",
		s.q.droppableLen)
}

// review943TwoShortWaits plays the ordinary life of a pool that is rarely exhausted: two
// brief waits less than one interval apart, each served well under target, then the
// backstop timer armed by the first wait fires on schedule.
func review943TwoShortWaits(t *testing.T, mode Mode, codel CoDelConfig) (*Snake[int], *testClock) {
	s, clock := review943Snake(&mode, codel)
	interval := codel.IntervalNs()
	served := codel.TargetNs() / 5

	s.Enqueue(1)
	// Shadow never arms the drop timer; the fire below is then a no-op.
	fireAt := clock.now + interval
	if s.dropTimerArmed {
		fireAt = s.dropTimerExpectedNs
	}
	clock.advance(served)
	_, ok, dropped := s.Dequeue()
	require.True(t, ok)
	require.Empty(t, dropped)

	clock.advance(fireAt - interval/2 - clock.now)
	s.Enqueue(2)
	clock.advance(served)
	_, ok, dropped = s.Dequeue()
	require.True(t, ok)
	require.Empty(t, dropped)
	require.Zero(t, s.Len())

	clock.advance(fireAt - clock.now)
	require.Empty(t, s.LockedDropTimerFired())
	return s, clock
}

// After those two waits the queue is empty and nothing was ever over target, so the
// controller should be idle (dropNextNs == 0) or still have a timer pending. It has
// neither: dropNextNs is left set with no timer to clear it. Shadow is the control: it
// resets the controller on every enqueue and is not affected.
func TestReview943_Bug_StaleEpisodeAfterTwoShortWaits(t *testing.T) {
	for _, mode := range []Mode{ModeShadow, ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			s, clock := review943TwoShortWaits(t, mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))

			t.Logf("queue empty: count=%d dropNextIn=%v timerArmed=%v",
				s.q.count, time.Duration(s.q.dropNextNs-clock.now), s.dropTimerArmed)
			assert.True(t, s.q.dropNextNs == 0 || s.dropTimerArmed,
				"queue is empty, dropNextNs is still set and no timer is armed: the next waiter replays every missed interval under the pool mutex")

			steps := 0
			interval := s.q.cfg.IntervalNs
			s.q.cfg.IntervalNs = func() int64 { steps++; return interval() }
			clock.advance((24 * time.Hour).Nanoseconds())
			s.Enqueue(3)
			t.Logf("first waiter after 24h idle: %d control-law steps", steps)
		})
	}
}

// The next waiter, however much later it arrives, steps the control law once per missed
// interval before it is queued (lockedEnqueueIf, "make sure we're all caught up"). This
// runs under the pool mutex. Run without -race for meaningful timings.
func TestReview943_Char_FirstWaiterAfterIdleReplaysMissedIntervals(t *testing.T) {
	for _, tc := range []struct {
		target, interval, idle time.Duration
	}{
		{5 * time.Millisecond, 100 * time.Millisecond, time.Hour},
		{5 * time.Millisecond, 100 * time.Millisecond, 24 * time.Hour},
		{5 * time.Millisecond, 100 * time.Millisecond, 7 * 24 * time.Hour},
		{5 * time.Millisecond, 100 * time.Millisecond, 30 * 24 * time.Hour},
		{time.Millisecond, 10 * time.Millisecond, 24 * time.Hour},
	} {
		steps := 0
		codel := review943ProdLikeCoDel(tc.target, tc.interval)
		interval := codel.IntervalNs
		codel.IntervalNs = func() int64 { steps++; return interval() }
		s, clock := review943TwoShortWaits(t, ModeEnabled, codel)

		clock.advance(tc.idle.Nanoseconds())
		steps = 0
		start := time.Now()
		_, dropped := s.Enqueue(3)
		elapsed := time.Since(start)

		require.Empty(t, dropped)
		t.Logf("target %v, interval %v, idle %v: the next waiter's enqueue takes %d control-law steps, %v under the pool mutex",
			tc.target, tc.interval, tc.idle, steps, elapsed)
	}

	// Baseline: the same enqueue on a controller that went idle cleanly.
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	s.Enqueue(1)
	clock.advance(time.Millisecond.Nanoseconds())
	s.Dequeue()
	clock.advance(s.dropTimerExpectedNs - clock.now)
	require.Empty(t, s.LockedDropTimerFired())
	require.Zero(t, s.q.dropNextNs)
	clock.advance((7 * 24 * time.Hour).Nanoseconds())
	start := time.Now()
	s.Enqueue(2)
	t.Logf("baseline, clean idle for 168h: %v", time.Since(start))
}

// With exponent 1 the drop times are interval*(1 + 1/2 + 1/3 + ...), so the number of
// requests shed grows exponentially with how long the queue has been over target. One
// advance call sheds everything that is due, down to keepDroppableFloor.
func TestReview943_Char_DropsVersusTimeOverTarget(t *testing.T) {
	const waiters = 20000
	for _, stall := range []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond, 500 * time.Millisecond,
		700 * time.Millisecond, time.Second,
	} {
		mode := ModeEnabled
		s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
		for i := range waiters {
			s.Enqueue(i)
		}
		clock.advance(stall.Nanoseconds())

		start := time.Now()
		_, ok, dropped := s.Dequeue()
		elapsed := time.Since(start)

		require.True(t, ok)
		t.Logf("oltp-read defaults (target 5ms, interval 100ms), %d waiters, over target for %v: one Dequeue sheds %d (left %d), %v under the pool mutex",
			waiters, stall, len(dropped), s.Len(), elapsed)
	}
}

// validateLoadshedConfig accepts any interval >= 1ns. With a few waiters parked at or
// below the floor, each timer fire steps the control law (now-dropNextNs)/interval times
// under the pool mutex. The production timer fires at most every 100ms (MinDropDelayNs).
func TestReview943_Char_TinyIntervalSpinsUnderLock(t *testing.T) {
	for _, interval := range []time.Duration{100 * time.Millisecond, time.Millisecond, time.Microsecond, 100 * time.Nanosecond} {
		mode := ModeEnabled
		s, clock := review943Snake(&mode, review943ProdLikeCoDel(interval, interval))
		for i := range keepDroppableFloor {
			s.Enqueue(i)
		}
		require.True(t, s.dropTimerArmed)
		clock.advance((100 * time.Millisecond).Nanoseconds())

		start := time.Now()
		dropped := s.LockedDropTimerFired()
		elapsed := time.Since(start)

		require.Empty(t, dropped)
		t.Logf("interval %v: one timer fire after 100ms takes %v under the pool mutex", interval, elapsed)
	}
}

// A waiter moved from the legacy list (EnqueueExisting) gets a fresh enqueue time, so
// for one target after the mode change its dequeue reads as a healthy sojourn and
// clears the dropping flag, however long it really waited.
func TestReview943_Char_MovedWaiterSojournRestartsAtTransition(t *testing.T) {
	mode := ModeEnabled
	s, clock := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))

	// Waiter 0 has been in the legacy list for a long time; the mode flips now.
	s.EnqueueExisting(0)
	for i := 1; i <= 10; i++ {
		s.Enqueue(i)
	}
	require.True(t, s.q.dropping)

	clock.advance(time.Millisecond.Nanoseconds())
	v, ok, _ := s.Dequeue()
	require.True(t, ok)
	require.Equal(t, 0, v)
	assert.False(t, s.q.dropping, "moved waiter dequeued within target of the transition clears dropping")

	// After one target has elapsed since the transition this no longer happens.
	s2, clock2 := review943Snake(&mode, review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond))
	s2.EnqueueExisting(0)
	for i := 1; i <= 10; i++ {
		s2.Enqueue(i)
	}
	clock2.advance((6 * time.Millisecond).Nanoseconds())
	_, ok, _ = s2.Dequeue()
	require.True(t, ok)
	assert.True(t, s2.q.dropping, "after one target the moved waiter's sojourn is over target again")
}

// Mode is re-read several times inside one Snake operation. Feed it a different value
// on every call and check the queue's bookkeeping survives.
func TestReview943_Char_ModeSkewWithinOneOperation(t *testing.T) {
	calls := 0
	clock := newTestClock()
	clock.advance(time.Second.Nanoseconds())
	s := NewSnake[int](SnakeConfig{
		CoDel: review943ProdLikeCoDel(5*time.Millisecond, 100*time.Millisecond),
		// Mostly enabled, so episodes build up and shed, with a different answer
		// slipped into the middle of an operation at co-prime periods.
		Mode: func() Mode {
			calls++
			switch {
			case calls%499 == 0:
				return ModeOff
			case calls%211 == 0:
				return ModeShadow
			}
			return ModeEnabled
		},
	})
	s.clockFunc = clock.nowFunc
	s.q.nowNs = clock.nowFunc

	enqueued, dequeued, shed, cancelled := 0, 0, 0, 0
	var handles []*Request[int]
	for i := range 50000 {
		clock.advance((3 * time.Millisecond).Nanoseconds())
		switch i % 5 {
		case 0, 1, 2:
			req, dropped := s.Enqueue(i)
			handles = append(handles, req)
			enqueued++
			shed += len(dropped)
		case 3:
			_, ok, dropped := s.Dequeue()
			if ok {
				dequeued++
			}
			shed += len(dropped)
		case 4:
			if s.Cancel(handles[len(handles)-1]) {
				cancelled++
			}
			shed += len(s.LockedDropTimerFired())
		}
		require.Equal(t, enqueued-dequeued-shed-cancelled, s.Len(), "iteration %d", i)
		require.Equal(t, s.Len(), s.q.lockedLen(), "iteration %d", i)
		require.Equal(t, s.Len(), s.q.droppableLen, "iteration %d", i)
	}
	drained := s.Drain()
	require.Equal(t, enqueued-dequeued-shed-cancelled, len(drained))
	require.Zero(t, s.Len())
	require.Zero(t, s.q.droppableLen)
	t.Logf("enqueued=%d dequeued=%d shed=%d cancelled=%d drained=%d modeCalls=%d", enqueued, dequeued, shed, cancelled, len(drained), calls)
}
