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
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const leaderTestDropIntervalNs = int64(10e9)

// newLeaderTestSnake returns a Snake in the given mode on a fake clock with a
// 1s interval. When enabled, each fire after a leaderTestDropIntervalNs clock
// advance sheds every droppable request above the floor.
func newLeaderTestSnake(mode Mode) (*Snake[string], *testClock) {
	clock := newTestClock()
	clock.now = 1
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return mode }
	s := NewSnake[string](cfg)
	s.clockFunc = clock.nowFunc
	s.q.nowNs = clock.nowFunc
	return s, clock
}

func fireAfterInterval(s *Snake[string], clock *testClock) []string {
	clock.advance(leaderTestDropIntervalNs)
	return s.LockedDropTimerFired(s.dropTimerGen)
}

// requireIndexesConsistent checks that every droppable request is in exactly
// the index its follower count selects, and that droppableLen counts both.
func requireIndexesConsistent(t *testing.T, s *Snake[string]) {
	t.Helper()
	wantDroppable, wantLeaders := 0, 0
	for e := s.q.queue.Front(); e != nil; e = e.Next() {
		req := e.Value
		switch {
		case !req.isDroppable():
			if req.bucketElem != nil {
				t.Fatalf("undroppable request %q is indexed", req.value)
			}
			continue
		case req.bucketElem == nil:
			t.Fatalf("droppable request %q is not indexed", req.value)
		case req.bucketIdx != req.priority-1:
			t.Fatalf("request %q with priority %d is in bucket %d", req.value, req.priority, req.bucketIdx)
		}
		if req.followers > 0 {
			wantLeaders++
		} else {
			wantDroppable++
		}
	}
	countIndex := func(idx *droppableIndex[string]) int {
		n := 0
		for b := range idx.buckets {
			l := idx.buckets[b].Len()
			if occupied := idx.occ[b>>6]&(1<<(uint(b)&63)) != 0; occupied != (l > 0) {
				t.Fatalf("bucket %d has %d requests but occupancy bit %v", b, l, occupied)
			}
			for e := idx.buckets[b].Front(); e != nil; e = e.Next() {
				if s.q.lockedIndexOf(e.Value) != idx {
					t.Fatalf("request %q with %d followers is in the wrong index", e.Value.value, e.Value.followers)
				}
			}
			n += l
		}
		return n
	}
	require.Equal(t, wantDroppable, countIndex(&s.q.droppable))
	require.Equal(t, wantLeaders, countIndex(&s.q.leaders))
	require.Equal(t, wantDroppable+wantLeaders, s.q.droppableLen)
}

func addFollowers(s *Snake[string], key string, priority, n int) {
	for range n {
		s.LockedMaybeInheritPriority(key, priority)
	}
}

func TestSnakeShedsLeadersWithFollowersLast(t *testing.T) {
	s, clock := newLeaderTestSnake(ModeEnabled)

	// The leaders are the oldest waiters and two stay at the least important
	// priority, so ordinary victim selection would shed them first.
	s.Enqueue("leader-1", 100, "k1")
	s.Enqueue("leader-2", 100, "k2")
	s.Enqueue("leader-3", 100, "k3")
	addFollowers(s, "k1", 100, 3)
	addFollowers(s, "k2", 100, 1)
	addFollowers(s, "k3", 1, 1)
	s.Enqueue("plain-100", 100, "")
	s.Enqueue("plain-50", 50, "")
	s.Enqueue("plain-1", 1, "")
	s.Enqueue("undroppable", PriorityUndroppable, "")
	requireIndexesConsistent(t, s)
	require.Equal(t, 6, s.q.droppableLen)

	// Waiters without followers go first, even more important ones, and only
	// down to the floor.
	assert.Equal(t, []string{"plain-100", "plain-50"}, fireAfterInterval(s, clock))
	assert.Equal(t, keepDroppableFloor, s.q.droppableLen)
	assert.Empty(t, fireAfterInterval(s, clock), "floor must hold")

	s.Enqueue("plain-100-late", 100, "")
	assert.Equal(t, []string{"plain-100-late"}, fireAfterInterval(s, clock))
	assert.Equal(t, []string{"plain-1"}, enqueueLeaderAndFire(t, s, clock, "leader-4", 50, "k4"),
		"a more important waiter without followers is shed before any leader")

	// Only leaders remain above the floor: the least important one is shed,
	// then the floor holds.
	assert.Equal(t, []string{"leader-1"}, enqueueLeaderAndFire(t, s, clock, "leader-5", 50, "k5"))
	assert.Equal(t, keepDroppableFloor, s.q.droppableLen)
	assert.Empty(t, fireAfterInterval(s, clock))
	requireIndexesConsistent(t, s)

	// Of the leaders, only leader-1 (the oldest at the least important
	// priority) was shed; the undroppable waiter was never a candidate.
	var remaining []string
	for e := s.q.queue.Front(); e != nil; e = e.Next() {
		remaining = append(remaining, e.Value.value)
	}
	assert.Equal(t, []string{"leader-2", "leader-3", "undroppable", "leader-4", "leader-5"}, remaining)
	assert.EqualValues(t, 5, s.ShedCount())
}

// enqueueLeaderAndFire enqueues a leader, registers one follower with it, and
// fires the drop timer after an interval.
func enqueueLeaderAndFire(t *testing.T, s *Snake[string], clock *testClock, value string, priority int, key string) []string {
	t.Helper()
	_, dropped := s.Enqueue(value, priority, key)
	require.Empty(t, dropped)
	require.NotNil(t, s.LockedMaybeInheritPriority(key, priority))
	return fireAfterInterval(s, clock)
}

func TestSnakeLeaderTierTracksFollowers(t *testing.T) {
	s, clock := newLeaderTestSnake(ModeEnabled)

	leader, _ := s.Enqueue("leader", 50, "k")
	plain, _ := s.Enqueue("plain", 60, "")
	assert.Equal(t, "plain", s.q.lockedFindLowestPriorityDroppable().Value.value)

	// A less important follower protects the leader without lowering its priority.
	require.Equal(t, leader, s.LockedMaybeInheritPriority("k", 70))
	assert.Equal(t, 50, leader.priority)
	assert.Equal(t, 1, leader.followers)
	assert.Equal(t, leader, s.q.leaders.max())
	assert.Equal(t, plain, s.q.droppable.max())
	requireIndexesConsistent(t, s)

	// A more important follower raises the leader within the leaders index.
	require.Equal(t, leader, s.LockedMaybeInheritPriority("k", 10))
	assert.Equal(t, 10, leader.priority)
	assert.Equal(t, 2, leader.followers)
	requireIndexesConsistent(t, s)

	// With no other droppable waiter, the leader is the victim.
	require.True(t, s.Cancel(plain))
	assert.Equal(t, leader, s.q.lockedFindLowestPriorityDroppable().Value)

	// Followers leaving: the leader stays protected until the last one leaves,
	// then becomes an ordinary waiter that keeps its inherited priority.
	plain, _ = s.Enqueue("plain", 60, "")
	s.LockedReleaseFollower(leader)
	assert.Equal(t, 1, leader.followers)
	assert.Equal(t, plain, s.q.lockedFindLowestPriorityDroppable().Value)
	s.LockedReleaseFollower(leader)
	assert.Zero(t, leader.followers)
	assert.Equal(t, 10, leader.priority)
	assert.Nil(t, s.q.leaders.max())
	requireIndexesConsistent(t, s)
	s.LockedReleaseFollower(leader)
	assert.Zero(t, leader.followers, "extra releases are ignored")
	requireIndexesConsistent(t, s)

	// An undroppable follower makes the leader undroppable; releasing it later
	// does not make the leader droppable again.
	require.Equal(t, leader, s.LockedMaybeInheritPriority("k", PriorityUndroppable))
	assert.False(t, leader.isDroppable())
	assert.Equal(t, 1, s.q.droppableLen)
	s.LockedReleaseFollower(leader)
	assert.False(t, leader.isDroppable())
	requireIndexesConsistent(t, s)

	// A leader that left the queue is not found by key, and releasing a
	// follower it had is a no-op.
	other, _ := s.Enqueue("other", 40, "other-key")
	require.Equal(t, other, s.LockedMaybeInheritPriority("other-key", 40))
	require.True(t, s.Cancel(other))
	assert.Nil(t, s.LockedMaybeInheritPriority("other-key", 40))
	s.LockedReleaseFollower(other)
	requireIndexesConsistent(t, s)
	assert.Equal(t, 1, s.q.droppableLen)

	// The one droppable waiter left is below the floor.
	assert.Empty(t, fireAfterInterval(s, clock))
}

func TestSnakeLeaderFollowersDoNotShedInShadowOrOff(t *testing.T) {
	for _, mode := range []Mode{ModeShadow, ModeOff} {
		t.Run(string(mode), func(t *testing.T) {
			s, clock := newLeaderTestSnake(mode)
			for i := range 8 {
				key := ""
				if i%2 == 0 {
					key = fmt.Sprintf("k%d", i)
				}
				_, dropped := s.Enqueue(fmt.Sprintf("r%d", i), 100, key)
				require.Empty(t, dropped)
				if key != "" {
					addFollowers(s, key, 100, 2)
				}
			}
			requireIndexesConsistent(t, s)
			assert.Equal(t, 8, s.q.droppableLen)
			assert.False(t, s.dropTimerArmed)
			assert.Empty(t, fireAfterInterval(s, clock))
			_, dropped := s.Enqueue("late", 100, "")
			assert.Empty(t, dropped)
			assert.Zero(t, s.ShedCount())
		})
	}
}

// TestSnakeLeaderVictimOrderModel runs random operations and checks after each
// one that the victim is a waiter without followers whenever one exists, and
// otherwise the least important leader, with both indexes consistent.
func TestSnakeLeaderVictimOrderModel(t *testing.T) {
	s, _ := newLeaderTestSnake(ModeShadow)
	rng := rand.New(rand.NewPCG(1, 2))
	var queued []*Request[string]
	nextKey := 0
	randomPriority := func() int {
		if rng.IntN(20) == 0 {
			return PriorityUndroppable
		}
		return 1 + rng.IntN(100)
	}
	pick := func() *Request[string] {
		for len(queued) > 0 {
			i := rng.IntN(len(queued))
			if queued[i].codelqElem != nil {
				return queued[i]
			}
			queued = append(queued[:i], queued[i+1:]...)
		}
		return nil
	}

	for range 20000 {
		switch op := rng.IntN(8); {
		case op < 2:
			nextKey++
			req, _ := s.Enqueue("r", randomPriority(), fmt.Sprintf("k%d", nextKey))
			queued = append(queued, req)
		case op < 5:
			if req := pick(); req != nil {
				require.Equal(t, req, s.LockedMaybeInheritPriority(req.priorityInheritanceKey, randomPriority()))
			}
		case op < 6:
			if req := pick(); req != nil {
				s.LockedReleaseFollower(req)
			}
		case op < 7:
			if req := pick(); req != nil {
				require.True(t, s.Cancel(req))
			}
		default:
			s.Dequeue()
		}

		requireIndexesConsistent(t, s)
		victim := s.q.lockedFindLowestPriorityDroppable()
		var want *Request[string]
		for e := s.q.queue.Front(); e != nil; e = e.Next() {
			req := e.Value
			if !req.isDroppable() {
				continue
			}
			if want == nil || victimRank(req) > victimRank(want) {
				want = req
			}
		}
		if want == nil {
			require.Nil(t, victim)
			continue
		}
		require.NotNil(t, victim)
		assert.Equal(t, victimRank(want), victimRank(victim.Value))
	}
}

// victimRank orders droppable requests by how readily they are shed: any
// request without followers before any leader, then least important first.
func victimRank(req *Request[string]) int {
	if req.followers == 0 {
		return 1000 + req.priority
	}
	return req.priority
}
