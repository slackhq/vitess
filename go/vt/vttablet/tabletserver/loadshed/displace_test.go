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

// An arrival displaces the request CoDel would shed next only if it is
// undroppable or strictly more important. Ties are not displaced, and neither
// are undroppable requests.
func TestSnakeDisplaceVictimRules(t *testing.T) {
	s, _ := newFakeClockSnake(enabledMode)
	s.EnqueueExisting(-1, PriorityUndroppable)
	for _, priority := range []int{20, 50, 80} {
		s.Enqueue(priority, priority, "")
	}

	for _, priority := range []int{80, 90, 100} {
		assert.False(t, s.MayDisplace(priority), "priority %d", priority)
		_, ok := s.LockedDisplace(priority)
		assert.False(t, ok, "priority %d must not displace a priority-80 request", priority)
	}
	assert.Equal(t, 4, s.Len())

	assert.True(t, s.MayDisplace(10))
	victim, ok := s.LockedDisplace(10)
	require.True(t, ok)
	assert.Equal(t, 80, victim)
	assert.Zero(t, s.ShedCount(), "a displacement is not a CoDel shed")

	for _, want := range []int{50, 20} {
		assert.True(t, s.MayDisplace(PriorityUndroppable))
		victim, ok = s.LockedDisplace(PriorityUndroppable)
		require.True(t, ok)
		assert.Equal(t, want, victim)
	}

	// Only the undroppable request is left.
	assert.False(t, s.MayDisplace(PriorityUndroppable))
	_, ok = s.LockedDisplace(PriorityUndroppable)
	assert.False(t, ok)
	assert.Equal(t, 1, s.Len())
	assert.Zero(t, s.ShedCount())
}

// Invalid arrival priorities rank as the default priority, as they do when
// they are enqueued.
func TestSnakeDisplaceUsesDefaultForInvalidPriority(t *testing.T) {
	s, _ := newFakeClockSnake(enabledMode)
	s.cfg.DefaultPriority = 30
	s.Enqueue(50, 50, "")

	assert.True(t, s.MayDisplace(500))
	victim, ok := s.LockedDisplace(-5)
	require.True(t, ok)
	assert.Equal(t, 50, victim)
}

// Displacement takes requests without followers first, like CoDel, and a
// droppable arrival never displaces a leader: shedding the leader would fail
// its followers too. Only an undroppable arrival displaces a leader.
func TestSnakeDisplacePrefersRequestsWithoutFollowers(t *testing.T) {
	s, _ := newFakeClockSnake(enabledMode)
	s.Enqueue(1, 100, "leader")
	s.Enqueue(2, 50, "")
	require.NotNil(t, s.LockedMaybeInheritPriority("leader", 100))

	victim, ok := s.LockedDisplace(10)
	require.True(t, ok)
	assert.Equal(t, 2, victim, "the request without followers goes first, though more important")

	for _, priority := range []int{1, 10, 99} {
		assert.False(t, s.MayDisplace(priority), "priority %d", priority)
		_, ok = s.LockedDisplace(priority)
		assert.False(t, ok, "a droppable arrival at priority %d must not displace a leader", priority)
	}
	assert.Equal(t, 1, s.Len())

	assert.True(t, s.MayDisplace(PriorityUndroppable))
	victim, ok = s.LockedDisplace(PriorityUndroppable)
	require.True(t, ok)
	assert.Equal(t, 1, victim)
	assert.False(t, s.MayDisplace(PriorityUndroppable))
}

// Shadow mode never sheds, so it never displaces either.
func TestSnakeDisplaceOnlyWhenEnabled(t *testing.T) {
	s, _ := newFakeClockSnake(func() Mode { return ModeShadow })
	s.Enqueue(100, 100, "")
	_, ok := s.LockedDisplace(PriorityUndroppable)
	assert.False(t, ok)
	assert.Equal(t, 1, s.Len())
	assert.Zero(t, s.ShedCount())
}

// The published victim priority always matches the request
// lockedFindLowestPriorityDroppable returns, through enqueues, dequeues,
// cancellations, CoDel drops, displacements and followers joining or leaving.
func TestSnakeVictimPriorityTracksQueue(t *testing.T) {
	for seed := range uint64(10) {
		rng := rand.New(rand.NewPCG(seed, 1))
		s, clock := newFakeClockSnake(enabledMode)
		var live []*Request[int]
		keys := []string{"", "a", "b", "c"}
		for step := range 3000 {
			switch op := rng.IntN(100); {
			case op < 30:
				priority := rng.IntN(101)
				req, _ := s.Enqueue(priority, priority, keys[rng.IntN(len(keys))])
				live = append(live, req)
			case op < 35:
				s.LockedMaybeInheritPriority(keys[1+rng.IntN(len(keys)-1)], rng.IntN(101))
			case op < 40:
				if len(live) > 0 {
					s.LockedReleaseFollower(live[rng.IntN(len(live))])
				}
			case op < 55:
				s.Dequeue()
			case op < 65:
				if len(live) > 0 {
					s.Cancel(live[rng.IntN(len(live))])
				}
			case op < 75:
				s.LockedDisplace(rng.IntN(101))
			case op < 85:
				if s.dropTimerArmed {
					fireDueDropTimer(t, s, clock)
				}
			default:
				clock.advance(rng.Int64N(int64(50 * time.Millisecond)))
			}

			want, leaders := PriorityUndroppable, false
			for elem := s.q.queue.Front(); elem != nil; elem = elem.Next() {
				switch req := elem.Value; {
				case !req.isDroppable():
				case req.followers > 0:
					leaders = true
				default:
					want = max(want, req.priority)
				}
			}
			if want == PriorityUndroppable && leaders {
				want = leaderVictimPriority
			}
			require.EqualValues(t, want, s.q.victimPriority.Load(), "seed %d step %d", seed, step)
		}
	}
}
