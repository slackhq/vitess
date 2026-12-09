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
	"math"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/list"
)

const (
	// maxDropsPerAdvance caps how many requests one control-law call sheds
	// while the owner holds its mutex. A stalled queue with a large backlog
	// can owe tens of thousands of drops at once; shedding them in one call
	// holds the mutex for milliseconds and wakes every shed waiter together.
	maxDropsPerAdvance = 1024

	// dropContinuationDelayNs is the timer delay used when a call stops at
	// maxDropsPerAdvance with drops still due. It is not subject to
	// MinDropDelayNs, so capping spreads the shedding out without materially
	// slowing it down.
	dropContinuationDelayNs = int64(time.Millisecond)
)

/*
    The main logic is in lockedRunTimer(), which acts as a modern state-space
    controller between "no persistent queue" and "has persistent queue".
    When it detects there is a persistent bad queue, it drops requests
    using the well known non-linear relationship of drop rate vs. throughput
    to achieve linear change in throughput (see lockedControlLaw()).

    All time units are in ns.

    Configuration:
        INTERVAL: window of time controller acts on; should be roughly the
            upper bound round trip time to detect persistent queue
        TARGET: 5-10% of round trip time / interval time preferably since
            a very small standing queue gives ~100% util of bottleneck link

    Queue State Vars:
        dropNextNs    int64 : when to drop next request. This may seem
                              redundant since lockedRunTimer is scheduled
                              to run at a particular time, but we need to track
                              this because that coroutine may not actually run
                              when it's supposed to, e.g. if the server is
                              overloaded. Seeded to now+interval/count^exp when a
                              dropping episode begins so the first fire paces
                              drops rather than draining the backlog.
        count           int : drop intensity. Determines the timer interval
                              via interval/count^exp. Increases during dropping,
                              decays during easing, until it reaches 1 (idle).

    CoDel states
    ============

        *---------------------------*
        | idle                      |       fully relaxed
        | * dropping: false         |
        | * count: 1                |
        | * timer: not armed        |
        *---------------------------*
                      |  ^
    episode armed:    |  |  easing timer fires, healthy,
    droppable enqueue  |  |  count decayed to 1
                      |  |
                      v  |
        *---------------------------*
        | easing                    |       gradually relaxing
        | * dropping: false         |       (transiently true after each
        | * count: > 1 (decaying)   |        re-arm; next fire re-checks health)
        | * timer: armed            |
        *---------------------------*
              |  ^            ^
    timer     |  |            | dequeue w/ sojourn < target
    fires,    |  |            | or queue emptied (sets dropping=false)
    NOT       |  | timer fires,
    healthy   |  | healthy (dropping=false)
              v  |
        *---------------------------*
        | dropping                  |       actively shedding
        | * dropping: true          |
        | * count: >= 1 (growing)   |
        | * timer: armed            |
        *---------------------------*

    A droppable enqueue arms the timer immediately. The episode leaves count==1
    only by the control-law ramp (count++ per drop). The timer re-arms while
    droppableLen>0 || count>1. A fire that arrives before dropNextNs (because
    dropNextNs moved later after the timer was armed) re-arms without acting,
    so an active episode always has a timer armed. When the droppable queue
    empties at count==1 the episode ends at once (dropNextNs=0); any pending
    timer then fires as a no-op.

    Health condition (checked each easing timer fire):
      healthy := dropping=false
      dropping is unset by lockedDequeue() when a dequeued request's queue-wait
      sojourn < target, and by lockedRemove/lockedDequeue when
      droppableLen reaches 0; reset each timer fire. Note:
      while easing, each re-arm transiently re-marks dropping=true; the next
      fire re-evaluates health.

    Timer lifecycle
    ===============

      *-------------*  ----| re-arms itself at interval/count^exp:
      | timer armed |      |   dropping: after each drop (shorter intervals)
      *-------------*  <---|   easing: after each count decay (longer intervals)
               ^  |
               |  |
 episode       |  | count eases to 1
 armed on      |  | (fully relaxed, nothing to do)
 enqueue       |  |
               |  v
      *-----------------*
      | timer not armed |
      *-----------------*

    The timer fires (lockedRunTimer) and branches on state:

      dropping=true:
        drop loop: while droppableLen>0 && now>=dropNextNs, drop+count++.
        re-arm if count > 1. One call drops at most maxDropsPerAdvance; if
        drops are still due it re-arms after dropContinuationDelayNs instead.

      dropping=false (easing), healthy:
        decay count via lockedEaseCount (log_EasingLogBase based).
        if count > 1: re-arm (easing continues)
        if count == 1: stop (→ idle)

      dropping=false (easing), NOT healthy:
        re-enter dropping at current count, then drop.
*/

type (
	// DroppedRequestError is returned when a request is dropped by the CoDel
	// queue due to persistent queue buildup.
	DroppedRequestError struct{}

	// CoDelConfig holds dynamic configuration functions for the CoDel algorithm.
	// All fields are functions to allow runtime tuning.
	CoDelConfig struct {
		IntervalNs        func() int64
		InitialIntervalNs func() int64
		TargetNs          func() int64
		InitialTargetNs   func() int64
		Exponent          func() float64
		MinDropDelayNs    func() int64

		// EasingLogBase controls how the drop count decays each easing timer
		// fire: count -= floor(log_base(count) / base), floored at 1. A larger
		// base yields a smaller step (gentler ease-out). Defaults to 3 when
		// unset or <= 1.
		EasingLogBase func() float64
	}

	// CoDelQueue methods prefixed locked* require the higher-level owner to hold its mutex.
	CoDelQueue[T any] struct {
		queue        *list.List[*Request[T]]
		dropping     bool
		dropNextNs   int64
		count        int
		droppableLen int
		// droppable indexes the droppable queue entries that have no
		// consolidated followers by priority, so the least-important one is
		// found in O(1) rather than an O(n) scan. droppableLen counts the
		// entries of droppable and leaders together: every insert into or
		// remove from either pairs with a ++/--, while a move between the two
		// leaves it unchanged. The keep-droppable floor applies to that total.
		droppable droppableIndex[T]
		// leaders indexes, the same way, the droppable entries that have at least
		// one consolidated follower. Shedding a leader fails all of its
		// followers, so victims are taken from leaders only once droppable is
		// empty.
		leaders droppableIndex[T]
		// victimPriority describes the request lockedFindLowestPriorityDroppable
		// returns: its priority if it has no followers, leaderVictimPriority if
		// it is a leader, or PriorityUndroppable when there is none. It is
		// published after every change to either index so that callers can tell
		// without the owner's mutex whether an arrival could displace anything
		// (Snake.MayDisplace).
		victimPriority atomic.Int64

		priorityInheritors map[string]*Request[T]

		cfg               CoDelConfig
		nowNs             func() int64
		scheduleDropTimer func(delayNs int64)
		stopDropTimer     func()
	}
)

func (e *DroppedRequestError) Error() string {
	return "request dropped by CoDel queue"
}

func newCoDelQueue[T any](cfg CoDelConfig, nowNs func() int64, scheduleDropTimer func(delayNs int64), stopDropTimer func()) *CoDelQueue[T] {
	q := &CoDelQueue[T]{
		queue:              list.New[*Request[T]](),
		count:              1,
		priorityInheritors: make(map[string]*Request[T]),
		cfg:                cfg,
		nowNs:              nowNs,
		scheduleDropTimer:  scheduleDropTimer,
		stopDropTimer:      stopDropTimer,
	}
	q.droppable.init()
	q.leaders.init()
	return q
}

func (q *CoDelQueue[T]) lockedLen() int {
	return q.queue.Len()
}

func (q *CoDelQueue[T]) lockedIsHealthy() bool {
	return !q.dropping
}

func (q *CoDelQueue[T]) lockedEnqueue(req *Request[T]) {
	q.lockedEnqueueIf(req, true)
}

// lockedEnqueueIf enqueues req. When enabled is false the queue acts as a plain
// FIFO: the request is still tracked as droppable, but no CoDel episode is armed
// and any in-flight episode is torn down (lockedDisable). This is how shadow/off
// modes run as a standard queue with no control law, timer, or drops.
func (q *CoDelQueue[T]) lockedEnqueueIf(req *Request[T], enabled bool) {
	now := q.nowNs()

	req.codelqEnqueuedAtNs = now
	req.codelqElem = q.queue.PushBack(req)
	if req.priorityInheritanceKey != "" {
		q.priorityInheritors[req.priorityInheritanceKey] = req
	}

	if req.isDroppable() {
		q.droppableLen++
		q.lockedIndexOf(req).insert(req)
		q.lockedPublishVictimPriority()
		if !enabled {
			q.lockedDisable()
			return
		}
		// droppableLen == 1 implies easing, so restart the interval
		if q.dropNextNs == 0 || q.droppableLen == 1 {
			// make sure we're all caught up
			if q.dropNextNs > 0 {
				q.lockedCatchUpEasing(now)
			}
			q.dropNextNs = q.lockedControlLaw(now)
			q.lockedArmDropTimer()
		}
	}
}

// lockedCatchUpEasing applies the easing steps that came due while the
// droppable queue was empty. Only count > 1 has anything to ease, and each
// step lowers count by at least one, so this runs at most count-1 times no
// matter how long the queue sat idle.
func (q *CoDelQueue[T]) lockedCatchUpEasing(now int64) {
	for q.count > 1 && now >= q.dropNextNs {
		q.count = q.lockedEaseCount()
		q.dropNextNs = q.lockedControlLaw(q.dropNextNs)
	}
}

// lockedEndRelaxedEpisode ends the episode once the droppable queue is empty
// and count has relaxed to 1: nothing is left to drop or ease, and the next
// droppable enqueue starts a fresh interval anyway. Clearing dropNextNs here
// means no stale deadline survives an idle period. A pending drop timer is
// left to expire; it finds no episode and does nothing, which is cheaper than
// stopping and re-creating a timer on every short burst. Not called from the
// drop loop, which updates dropNextNs itself.
func (q *CoDelQueue[T]) lockedEndRelaxedEpisode() {
	if q.droppableLen == 0 && q.count == 1 {
		q.dropping = false
		q.dropNextNs = 0
	}
}

// lockedDisable tears down any active CoDel episode and returns the queue to
// idle so it behaves as a plain FIFO. Idempotent.
func (q *CoDelQueue[T]) lockedDisable() {
	q.dropping = false
	q.dropNextNs = 0
	q.count = 1
	q.stopDropTimer()
}

// lockedEnable re-seeds the control law and arms the drop timer if there is a
// droppable backlog and no episode is already armed. Idempotent.
func (q *CoDelQueue[T]) lockedEnable() {
	if q.dropNextNs != 0 || q.droppableLen == 0 {
		return
	}
	now := q.nowNs()
	q.dropNextNs = q.lockedControlLaw(now)
	q.lockedArmDropTimer()
}

func (q *CoDelQueue[T]) lockedPeek() *Request[T] {
	first := q.queue.Front()
	if first == nil {
		return nil
	}
	return first.Value
}

func (q *CoDelQueue[T]) lockedFind(match func(T) bool) *Request[T] {
	for e := q.queue.Front(); e != nil; e = e.Next() {
		req := e.Value
		if match(req.value) {
			return req
		}
	}
	return q.lockedPeek()
}

func (q *CoDelQueue[T]) lockedRemove(r *Request[T]) {
	if r.codelqElem == nil {
		return
	}
	q.queue.Remove(r.codelqElem)
	r.codelqElem = nil
	if r.priorityInheritanceKey != "" && q.priorityInheritors[r.priorityInheritanceKey] == r {
		delete(q.priorityInheritors, r.priorityInheritanceKey)
	}

	if r.isDroppable() {
		q.lockedRemoveDroppable(r)
	}
}

func (q *CoDelQueue[T]) lockedRemoveDroppable(r *Request[T]) {
	q.droppableLen--
	q.lockedIndexOf(r).remove(r)
	q.lockedPublishVictimPriority()
	if q.droppableLen == 0 && q.dropping {
		q.dropping = false
	}
}

// lockedIndexOf returns the index that holds droppable request r: leaders if it
// has consolidated followers, droppable otherwise. Callers that change
// r.followers or r.priority must remove r from its index first and re-insert it
// afterwards.
func (q *CoDelQueue[T]) lockedIndexOf(r *Request[T]) *droppableIndex[T] {
	if r.followers > 0 {
		return &q.leaders
	}
	return &q.droppable
}

// lockedAddFollower registers a consolidated follower of the given priority
// with queued request r. r inherits the follower's priority if it is more
// important, becoming undroppable for an undroppable follower, and a droppable
// r moves to the leaders index.
func (q *CoDelQueue[T]) lockedAddFollower(r *Request[T], priority int) {
	if !r.isDroppable() {
		r.followers++
		return
	}
	if priority == PriorityUndroppable {
		q.lockedRemoveDroppable(r)
		r.priority = priority
		r.followers++
		return
	}
	if r.followers > 0 && priority >= r.priority {
		// Already a leader at this priority or a more important one.
		r.followers++
		return
	}
	q.lockedIndexOf(r).remove(r)
	r.priority = min(r.priority, priority)
	r.followers++
	q.leaders.insert(r)
	q.lockedPublishVictimPriority()
}

// lockedRemoveFollower deregisters one consolidated follower of queued request
// r. When r has no followers left it moves back to the droppable index, keeping
// any inherited priority. No-op once r has left the queue.
func (q *CoDelQueue[T]) lockedRemoveFollower(r *Request[T]) {
	if r.codelqElem == nil || r.followers == 0 {
		return
	}
	if !r.isDroppable() || r.followers > 1 {
		r.followers--
		return
	}
	q.leaders.remove(r)
	r.followers = 0
	q.droppable.insert(r)
	q.lockedPublishVictimPriority()
}

func (q *CoDelQueue[T]) lockedDequeue(r *Request[T]) {
	// CoDel health check, measured at dequeue: if this request's queue-wait
	// (now - enqueue) was under target, the system is healthy — leave the
	// dropping state. Separate from the droppableLen==0 clear below.
	if q.nowNs()-r.codelqEnqueuedAtNs < q.lockedTargetNs() {
		q.dropping = false
	}
	q.lockedRemove(r)
	q.lockedEndRelaxedEpisode()
}

// lockedCancel removes a request that left the queue without being served.
func (q *CoDelQueue[T]) lockedCancel(r *Request[T]) {
	q.lockedRemove(r)
	q.lockedEndRelaxedEpisode()
}

// lockedFindLowestPriorityDroppable finds the next element to shed, or nil if
// no droppable element exists. Droppable elements without consolidated
// followers go first, least important (oldest one at the highest numeric
// priority) first; leaders with followers are considered only when none of
// those is left, in the same order. O(1) via the two priority indexes.
func (q *CoDelQueue[T]) lockedFindLowestPriorityDroppable() *list.Element[*Request[T]] {
	req := q.droppable.max()
	if req == nil {
		req = q.leaders.max()
	}
	if req == nil {
		return nil
	}
	return req.codelqElem
}

// leaderVictimPriority is published as the victim priority when the next
// victim is a leader. Only an undroppable arrival outranks a leader.
const leaderVictimPriority = -1

func (q *CoDelQueue[T]) lockedPublishVictimPriority() {
	priority := int64(PriorityUndroppable)
	if req := q.droppable.max(); req != nil {
		priority = int64(req.priority)
	} else if q.leaders.max() != nil {
		priority = leaderVictimPriority
	}
	q.victimPriority.Store(priority)
}

// lockedRunTimer runs the CoDel drop logic. It is invoked both by the backstop
// timer and synchronously from the dequeue path, so shedding is driven
// as slots free rather than waiting for the (possibly late) timer to fire.
func (q *CoDelQueue[T]) lockedRunTimer(dropFn func() bool) {
	q.lockedRunTimerLimited(dropFn, -1)
}

// lockedRunTimerLimited is lockedRunTimer with at most maxDrops drops per call
// (maxDrops < 0 means no limit). If it stops at the limit with drops still
// due, it schedules a short continuation timer instead of the usual
// MinDropDelayNs one, and leaves the dropping state as the control law left
// it so the next call resumes where this one stopped.
func (q *CoDelQueue[T]) lockedRunTimerLimited(dropFn func() bool, maxDrops int) {
	now := q.nowNs()

	// Paced work: only advance the drop/ease control law and re-arm when a drop
	// is actually due. dropNextNs==0 means no episode is armed and none is due.
	if q.dropNextNs == 0 || now < q.dropNextNs {
		return
	}

	if q.lockedAdvanceLimited(now, dropFn, maxDrops) {
		q.scheduleDropTimer(dropContinuationDelayNs)
		return
	}

	if q.droppableLen > 0 || q.count > 1 {
		q.lockedArmDropTimer()
	} else {
		q.dropNextNs = 0
	}
}

// lockedAdvanceLimited runs the clock-driven core of the CoDel control law: it
// sheds every request that is due (now >= dropNextNs) while dropping, ramping
// count, then eases count back down while healthy. Every action is gated on
// the fresh `now`, so calling it is idempotent and safe outside the timer —
// the dequeue path invokes it to shed stale requests in real time rather than
// waiting on the possibly-late backstop timer. It does NOT arm/disarm the
// timer. It makes at most maxDrops drops (maxDrops < 0 means no limit) and
// reports whether it stopped at that limit with more control-law steps still
// due.
func (q *CoDelQueue[T]) lockedAdvanceLimited(now int64, dropFn func() bool, maxDrops int) bool {
	drops := 0
	// Step the control law per interval while a drop is due AND there is still
	// work to do: either a droppable backlog to shed, or an elevated count that
	// must ease back to 1. The count>1 term is essential for recovery — once the
	// queue drains (droppableLen==0) the ease branch still needs to run to decay
	// count and end the episode, otherwise the queue never returns to healthy.
	for now >= q.dropNextNs && (q.droppableLen > 0 || q.count > 1) && (maxDrops < 0 || drops < maxDrops) {
		// Dropping: actively shed load.
		dropped := false
		if q.dropping {
			dropped = dropFn()
			if dropped {
				drops++
				q.count++
				q.dropNextNs = q.lockedControlLaw(q.dropNextNs)
			}
		}
		if !dropped {
			// System is healthy this interval — continue easing down.
			q.count = q.lockedEaseCount()
			q.dropNextNs = q.lockedControlLaw(q.dropNextNs)
		}

		q.dropping = false

		// If a request arrived before the end of the interval then it is a
		// candidate for dropping.
		if q.droppableLen > 0 {
			if first := q.lockedPeek(); first != nil && first.codelqEnqueuedAtNs < q.dropNextNs {
				q.dropping = true
			}
		}
	}
	return maxDrops >= 0 && drops >= maxDrops && now >= q.dropNextNs && (q.droppableLen > 0 || q.count > 1)
}

// lockedEaseCount returns the next drop count during easing:
// count -= floor(log_base(count) / base), floored at 1. A larger base yields a
// smaller step (gentler ease-out); base defaults to 3 when unset or <= 1.
func (q *CoDelQueue[T]) lockedEaseCount() int {
	base := 3.0
	if q.cfg.EasingLogBase != nil {
		base = q.cfg.EasingLogBase()
	}
	if base <= 1 {
		base = 3.0
	}
	step := int(math.Log(float64(q.count)) / math.Log(base) / base)
	return max(q.count-max(step, 1), 1)
}

// lockedControlLaw computes the next drop time. The interval shrinks in
// inverse proportion to count^exponent, exploiting the non-linear
// relationship between drop rate and throughput to achieve linear change
// in throughput.
func (q *CoDelQueue[T]) lockedControlLaw(t int64) int64 {
	return t + q.lockedCurrentInterval()
}

func (q *CoDelQueue[T]) lockedTargetNs() int64 {
	if q.count == 1 && q.cfg.InitialTargetNs != nil {
		if target := q.cfg.InitialTargetNs(); target > 0 {
			return target
		}
	}
	return q.cfg.TargetNs()
}

// The interval is compressed whenever count > 1 — both in the dropping state
// and during easing (!dropping, count > 1), so that the ease-out timer fires
// at progressively longer intervals as the count decays toward 1.
func (q *CoDelQueue[T]) lockedCurrentInterval() int64 {
	interval := q.cfg.IntervalNs()
	if q.count <= 1 {
		if q.cfg.InitialIntervalNs != nil {
			if initialInterval := q.cfg.InitialIntervalNs(); initialInterval > 0 {
				return initialInterval
			}
		}
		return interval
	}
	exp := q.cfg.Exponent()
	result := int64(float64(interval) / math.Pow(float64(q.count), exp))
	// Floor of 1ns ensures lockedControlLaw always makes forward progress.
	return max(result, 1)
}

func (q *CoDelQueue[T]) lockedArmDropTimer() {
	// Mark the episode active for this armed interval; the next timer fire
	// re-evaluates health.
	q.dropping = q.droppableLen > 0
	q.lockedScheduleDropTimer()
}

// lockedEnsureDropTimer keeps the backstop invariant: while an episode is
// active (dropNextNs != 0) and has work left (droppableLen > 0 || count > 1),
// a drop timer is armed. Unlike lockedArmDropTimer it leaves the health state
// alone, so it is safe to call when no interval boundary has passed.
func (q *CoDelQueue[T]) lockedEnsureDropTimer() {
	if q.dropNextNs != 0 && (q.droppableLen > 0 || q.count > 1) {
		q.lockedScheduleDropTimer()
	}
}

func (q *CoDelQueue[T]) lockedScheduleDropTimer() {
	delay := max(q.dropNextNs-q.nowNs(), q.cfg.MinDropDelayNs())
	q.scheduleDropTimer(delay)
}
