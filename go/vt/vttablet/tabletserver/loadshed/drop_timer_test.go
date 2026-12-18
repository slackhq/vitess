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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two short bursts less than one interval apart: the second re-seeds the drop
// deadline while the first burst's timer stays armed for the old one, so that
// timer fires early. With no further Get or Put only the backstop timer can
// shed, so the early fire must leave a timer armed, without shedding or
// changing the health state.
func TestSnakeDropTimerReArmsAfterEarlyFire(t *testing.T) {
	ms := int64(time.Millisecond)
	const waiters = 10
	for _, tc := range []struct {
		name     string
		dropping bool
	}{
		{name: "dropping", dropping: true},
		// A dequeue under target clears dropping while droppable work stays
		// queued. armDropTimer would set dropping again, so this case
		// fails if the early path uses it.
		{name: "not dropping", dropping: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newTestClock()
			// No DropTimerFired callback, so no real timer runs; the test fires it.
			s := NewSnake[int](SnakeConfig{
				CoDel: catchUpCoDelConfig(), // 5ms target, 100ms interval, 100ms minimum drop delay
				Mode:  func() Mode { return ModeEnabled },
			})
			s.clockFunc = clock.nowFunc

			// Burst 1 arms the timer for 100ms.
			s.Enqueue(0, "", 1, "")
			require.True(t, s.dropTimerArmed)
			require.Equal(t, 100*ms, s.dropTimerExpectedNs)
			clock.now = 40 * ms
			s.Dequeue()

			// Burst 2 re-seeds dropNextNs to 160ms; the armed timer keeps 100ms.
			clock.now = 60 * ms
			for i := 1; i <= waiters; i++ {
				s.Enqueue(i, "", 1, "")
			}
			queued := waiters
			if !tc.dropping {
				clock.now = 61 * ms
				s.Dequeue() // waited 1ms, under the 5ms target
				queued--
			}
			// The pool now stalls: no Get or Put from here on.
			require.Equal(t, 160*ms, s.q.codelq.dropNextNs)
			require.Equal(t, 100*ms, s.dropTimerExpectedNs)
			require.Equal(t, tc.dropping, s.q.codelq.dropping)
			require.Equal(t, queued, s.q.lockedDroppableLen())
			count := s.q.lockedCount()

			clock.now = 100 * ms
			assert.Empty(t, s.LockedDropTimerFired(), "the early fire must not shed")
			assert.Equal(t, count, s.q.lockedCount())
			assert.Equal(t, tc.dropping, s.q.codelq.dropping)
			require.True(t, s.dropTimerArmed, "the early fire must leave a timer armed")

			// Later fires shed down to the floor with no other traffic.
			shed := 0
			for range 50 {
				require.True(t, s.dropTimerArmed)
				clock.now = s.dropTimerExpectedNs
				shed += len(s.LockedDropTimerFired())
			}
			assert.Equal(t, queued-keepDroppableFloor, shed)
			assert.Equal(t, keepDroppableFloor, s.q.lockedDroppableLen())
		})
	}
}
