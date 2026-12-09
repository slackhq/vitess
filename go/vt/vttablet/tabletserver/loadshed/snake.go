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
	"strconv"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/stats"
)

type (
	Mode string

	// SnakeConfig uses callbacks so runtime changes do not require rebuilding the queue.
	SnakeConfig struct {
		CoDel            CoDelConfig
		DefaultPriority  int
		Mode             func() Mode
		DropTimerFired   func(generation uint64)
		ShadowTimerFired func()
	}

	// Snake owns queueing and shedding; its caller owns execution capacity and handoff.
	Snake[T any] struct {
		q              *CoDelQueue[T]
		dropTimer      *time.Timer
		dropTimerArmed bool
		// dropTimerGen identifies the armed timer. Stop cannot cancel a
		// callback that is already waiting for the owner's mutex, so each
		// callback carries the generation it was armed with and stale ones are
		// ignored.
		dropTimerGen uint64
		// Kept separately from dropNextNs to measure scheduler delay, and to
		// decide whether a new arm needs an earlier timer.
		dropTimerExpectedNs int64
		shadowTimer         *time.Timer
		shadowTimerArmed    bool
		cfg                 SnakeConfig
		clockFunc           func() int64
		length              atomic.Int64
		// maxDropsPerAdvance caps the drops of one control-law call; see the
		// constant of the same name. Tests set it to -1 for an uncapped baseline.
		maxDropsPerAdvance int

		shedCount atomic.Int64
		// shedByPriority breaks shedCount down by the shed request's priority label
		// ("0" undroppable, "1" most important .. "100" least), so operators can
		// see whether the queue is correctly shedding low-priority traffic first
		// rather than eating high-priority requests. Nil until PublishStats
		// registers it (tests build a Snake without it); the shed path nil-checks.
		// Its sum equals shedCount.
		shedByPriority *stats.CountersWithMultiLabels
		// acquireByPriority counts every enqueue, labeled by the same caller
		// priority as shedByPriority, so shed rate per priority class can be
		// computed exactly (shedByPriority / acquireByPriority) rather than from
		// assumed offered-load weights. Nil until PublishStats registers it.
		acquireByPriority *stats.CountersWithMultiLabels

		sojourn      *stats.Histogram
		queueLen     *stats.Histogram
		droppableLen *stats.Histogram
		interval     *stats.Histogram
		dropCount    *stats.Histogram
		timerLag     *stats.Histogram

		initialTargetShadow         initialTargetShadowTracker
		initialTargetShadowRequired *stats.Histogram
		initialTargetShadowCensored atomic.Int64

		droppingNanos   atomic.Int64
		droppingSinceNs atomic.Int64
	}
)

const (
	ModeOff     Mode = "off"
	ModeShadow  Mode = "shadow"
	ModeEnabled Mode = "enabled"

	keepDroppableFloor = 4
)

var epoch = time.Now()

func defaultClock() int64 {
	return time.Since(epoch).Nanoseconds()
}

func NewSnake[T any](cfg SnakeConfig) *Snake[T] {
	s := &Snake[T]{
		cfg:          cfg,
		clockFunc:    defaultClock,
		sojourn:      stats.NewHistogram("", "", loadshedBucketCutoffs),
		queueLen:     stats.NewHistogram("", "", lengthBucketCutoffs),
		droppableLen: stats.NewHistogram("", "", lengthBucketCutoffs),
		interval:     stats.NewHistogram("", "", intervalBucketCutoffs),
		dropCount:    stats.NewHistogram("", "", lengthBucketCutoffs),
		timerLag:     stats.NewHistogram("", "", loadshedBucketCutoffs),

		initialTargetShadowRequired: stats.NewHistogram("", "", initialTargetShadowMetricCutoffsMs),
	}
	s.q = newCoDelQueue[T](cfg.CoDel, defaultClock, s.lockedScheduleDropTimer, s.lockedStopDropTimer)
	s.maxDropsPerAdvance = maxDropsPerAdvance
	return s
}

func (s *Snake[T]) lockedObserveLengths() {
	s.queueLen.Add(int64(s.q.lockedLen()))
	s.droppableLen.Add(int64(s.q.droppableLen))
}

func (s *Snake[T]) Enqueue(value T, priority int, priorityInheritanceKey string) (*Request[T], []T) {
	return s.enqueue(value, priority, priorityInheritanceKey, true)
}

func (s *Snake[T]) EnqueueExisting(value T, priority int) (*Request[T], []T) {
	return s.enqueue(value, priority, "", false)
}

func (s *Snake[T]) priorityOrDefault(priority int) int {
	if !IsValidPriority(priority) {
		return s.cfg.DefaultPriority
	}
	return priority
}

func (s *Snake[T]) enqueue(value T, priority int, priorityInheritanceKey string, recordAcquire bool) (*Request[T], []T) {
	priority = s.priorityOrDefault(priority)
	if recordAcquire && s.acquireByPriority != nil {
		s.acquireByPriority.Add([]string{strconv.Itoa(priority)}, 1)
	}
	req := newRequest(value, priority)
	req.priorityInheritanceKey = priorityInheritanceKey
	s.q.lockedEnqueueIf(req, s.loadsheddingAllowed())
	s.length.Add(1)
	s.lockedObserveInitialTargetShadow(nil)
	s.lockedStartInitialTargetShadow(req)
	dropped := s.lockedEnqueueAdvance()
	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return req, s.droppedValues(dropped)
}

func (s *Snake[T]) Dequeue() (T, bool, []T) {
	return s.dequeue(nil)
}

func (s *Snake[T]) DequeueMatching(match func(T) bool) (T, bool, []T) {
	return s.dequeue(match)
}

func (s *Snake[T]) dequeue(match func(T) bool) (T, bool, []T) {
	pending := s.lockedEnqueueAdvance()
	req := s.q.lockedPeek()
	if match != nil {
		req = s.q.lockedFind(match)
	}
	var value T
	ok := false
	if req != nil {
		s.q.lockedDequeue(req)
		s.length.Add(-1)
		now := s.clockFunc()
		s.lockedAccrueDropping(now)
		sojournNs := now - req.codelqEnqueuedAtNs
		s.lockedObserveInitialTargetShadowAt(now, &sojournNs)
		s.sojourn.Add(sojournNs)
		value = req.value
		ok = true
		var zero T
		req.value = zero
	}
	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return value, ok, s.droppedValues(pending)
}

func (s *Snake[T]) Len() int {
	return int(s.length.Load())
}

// CountMatching requires the caller to hold the mutex protecting the Snake.
func (s *Snake[T]) CountMatching(match func(T) bool) int {
	count := 0
	for elem := s.q.queue.Front(); elem != nil; elem = elem.Next() {
		req := elem.Value
		if match(req.value) {
			count++
		}
	}
	return count
}

// Drain bypasses shedding and requires the caller to hold the parent mutex.
func (s *Snake[T]) Drain() []T {
	s.lockedObserveInitialTargetShadow(nil)
	s.q.lockedDisable()

	values := make([]T, 0, s.Len())
	for {
		req := s.q.lockedPeek()
		if req == nil {
			break
		}
		s.q.lockedDequeue(req)
		s.length.Add(-1)
		values = append(values, req.value)
		var zero T
		req.value = zero
	}

	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return values
}

func (s *Snake[T]) Cancel(req *Request[T]) bool {
	if req.codelqElem == nil {
		return false
	}
	s.q.lockedCancel(req)
	s.length.Add(-1)
	var zero T
	req.value = zero
	s.lockedObserveInitialTargetShadow(nil)
	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return true
}

// LockedMaybeInheritPriority registers a consolidated follower of the given
// priority with the leader queued under priorityInheritanceKey, if any, and
// returns the leader's request (nil if no such leader is queued). The leader
// inherits the follower's priority if it is more important. Because shedding
// the leader fails its followers too, a droppable leader with followers is shed
// only after every droppable request without followers.
func (s *Snake[T]) LockedMaybeInheritPriority(priorityInheritanceKey string, priority int) *Request[T] {
	req := s.q.priorityInheritors[priorityInheritanceKey]
	if req == nil {
		return nil
	}
	s.q.lockedAddFollower(req, priority)
	// An undroppable follower makes the leader undroppable, which can empty
	// the droppable queue outside a dequeue or cancel.
	s.q.lockedEndRelaxedEpisode()
	s.lockedObserveDropping()
	return req
}

// LockedReleaseFollower deregisters a follower that LockedMaybeInheritPriority
// registered with leader, for a follower that stops waiting while its leader is
// still queued. A leader left without followers becomes an ordinary droppable
// request again but keeps any inherited priority. No-op once the leader has
// left the queue.
func (s *Snake[T]) LockedReleaseFollower(leader *Request[T]) {
	s.q.lockedRemoveFollower(leader)
}

// outranks reports whether an arrival at priority should displace a queued
// droppable request from a full waitlist. Requests rank in drop order: every
// leader (a request with consolidated followers) ranks above every request
// without followers, and within a tier a numerically smaller priority ranks
// higher. A new arrival has no followers yet. So an undroppable arrival
// outranks every droppable request; otherwise an arrival outranks only a
// request without followers at a strictly less important priority. Ties do
// not displace, and a droppable arrival never displaces a leader, whose
// followers would all fail with it.
func outranks(priority, victimPriority int, victimIsLeader bool) bool {
	return priority == PriorityUndroppable || (!victimIsLeader && victimPriority > priority)
}

// MayDisplace reports, without the parent mutex, whether LockedDisplace could
// find a request for an arrival at priority to displace. It reads state
// published under the mutex and may be stale, so a true result must be
// confirmed by LockedDisplace. A false result lets a full waitlist reject the
// arrival without taking the mutex.
func (s *Snake[T]) MayDisplace(priority int) bool {
	switch victimPriority := int(s.q.victimPriority.Load()); victimPriority {
	case PriorityUndroppable:
		return false
	case leaderVictimPriority:
		return outranks(s.priorityOrDefault(priority), 0, true)
	default:
		return outranks(s.priorityOrDefault(priority), victimPriority, false)
	}
}

// LockedDisplace makes room in a full waitlist for an arrival at priority. If
// shedding is enabled and the arrival outranks the request CoDel would shed
// next (lockedFindLowestPriorityDroppable, which takes requests without
// followers first), that request is removed and returned so the caller can
// fail it. Undroppable requests are never displaced, and leaders only by
// undroppable arrivals. A displacement is a waiter-cap decision, not a CoDel
// one, so it is not counted in ShedCount or ShedByPriority; the caller counts
// it. Requires the caller to hold the parent mutex.
func (s *Snake[T]) LockedDisplace(priority int) (T, bool) {
	var zero T
	if !s.loadsheddingAllowed() {
		return zero, false
	}
	elem := s.q.lockedFindLowestPriorityDroppable()
	if elem == nil || !outranks(s.priorityOrDefault(priority), elem.Value.priority, elem.Value.followers > 0) {
		return zero, false
	}
	victim := elem.Value
	s.q.lockedCancel(victim)
	s.length.Add(-1)
	displaced := victim.value
	victim.value = zero
	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return displaced, true
}

func (s *Snake[T]) CancelMatching(match func(T) bool) bool {
	for elem := s.q.queue.Front(); elem != nil; elem = elem.Next() {
		req := elem.Value
		if match(req.value) {
			return s.Cancel(req)
		}
	}
	return false
}

// lockedEnqueueAdvance lets arrivals drive shedding before the backstop timer.
func (s *Snake[T]) lockedEnqueueAdvance() []*Request[T] {
	s.lockedObserveInitialTargetShadow(nil)
	if !s.loadsheddingAllowed() {
		s.q.lockedDisable()
		return nil
	}

	s.q.lockedEnable()
	var dropped []*Request[T]
	s.q.lockedRunTimerLimited(func() bool {
		if s.q.droppableLen <= keepDroppableFloor {
			return false
		}
		elem := s.q.lockedFindLowestPriorityDroppable()
		if elem == nil {
			return false
		}
		req := elem.Value
		s.q.lockedRemove(req)
		dropped = append(dropped, req)
		return true
	}, s.maxDropsPerAdvance)
	s.interval.Add(s.q.lockedCurrentInterval())
	s.dropCount.Add(int64(s.q.count))
	return dropped
}

func (s *Snake[T]) lockedObserveDropping() {
	dropping := !s.q.lockedIsHealthy()
	if dropping == (s.droppingSinceNs.Load() != 0) {
		return
	}
	s.lockedAccrueDropping(s.clockFunc())
}

func (s *Snake[T]) lockedAccrueDropping(now int64) {
	dropping := !s.q.lockedIsHealthy()
	switch {
	case dropping && s.droppingSinceNs.Load() == 0:
		s.droppingSinceNs.Store(now)
	case !dropping && s.droppingSinceNs.Load() != 0:
		s.droppingNanos.Add(now - s.droppingSinceNs.Swap(0))
	}
}

func (s *Snake[T]) loadsheddingAllowed() bool {
	return s.mode() == ModeEnabled
}

func (s *Snake[T]) mode() Mode {
	if s.cfg.Mode == nil {
		return ModeOff
	}
	return s.cfg.Mode()
}

func (s *Snake[T]) droppedValues(requests []*Request[T]) []T {
	if len(requests) == 0 {
		return nil
	}
	values := make([]T, len(requests))
	for i, req := range requests {
		s.length.Add(-1)
		s.shedCount.Add(1)
		if s.shedByPriority != nil {
			s.shedByPriority.Add([]string{strconv.Itoa(req.priority)}, 1)
		}
		values[i] = req.value
		var zero T
		req.value = zero
	}
	return values
}

// ShedCount counts CoDel drops. It excludes context cancellations and
// waiter-cap displacements (LockedDisplace).
func (s *Snake[T]) ShedCount() int64 {
	return s.shedCount.Load()
}

func (s *Snake[T]) DroppingNanos() int64 {
	total := s.droppingNanos.Load()
	if since := s.droppingSinceNs.Load(); since != 0 {
		total += s.clockFunc() - since
	}
	return total
}

// lockedScheduleDropTimer makes sure a drop timer fires no later than delayNs
// from now. An armed timer that is already due by then is kept: if it fires
// before the next drop is due, LockedDropTimerFired re-arms it. An armed timer
// that would fire later is replaced, so the backstop is never late.
func (s *Snake[T]) lockedScheduleDropTimer(delayNs int64) {
	dueNs := s.clockFunc() + delayNs
	if s.dropTimerArmed {
		if s.dropTimerExpectedNs <= dueNs {
			return
		}
		s.lockedStopDropTimer()
	}
	s.dropTimerGen++
	s.dropTimerArmed = true
	s.dropTimerExpectedNs = dueNs
	if fired := s.cfg.DropTimerFired; fired != nil {
		generation := s.dropTimerGen
		s.dropTimer = time.AfterFunc(time.Duration(delayNs)*time.Nanosecond, func() {
			fired(generation)
		})
	}
}

func (s *Snake[T]) lockedStopDropTimer() {
	if !s.dropTimerArmed {
		return
	}
	s.dropTimerArmed = false
	if s.dropTimer != nil {
		s.dropTimer.Stop()
	}
}

// LockedDropTimerGeneration returns the generation of the most recently armed
// drop timer. It requires the caller to hold the parent mutex.
func (s *Snake[T]) LockedDropTimerGeneration() uint64 {
	return s.dropTimerGen
}

// LockedDropTimerFired runs the backstop drop timer armed with generation. The
// SnakeConfig.DropTimerFired callback receives that generation and must call
// this with the parent mutex held. It is a no-op for a timer that was stopped
// or replaced after its callback started.
func (s *Snake[T]) LockedDropTimerFired(generation uint64) []T {
	if !s.dropTimerArmed || generation != s.dropTimerGen {
		return nil
	}
	s.dropTimerArmed = false
	// Timer lag exposes CPU contention that delays shedding.
	if lag := s.clockFunc() - s.dropTimerExpectedNs; lag > 0 {
		s.timerLag.Add(lag)
	} else {
		s.timerLag.Add(0)
	}
	s.lockedObserveInitialTargetShadow(nil)
	dropped := s.lockedEnqueueAdvance()
	// The timer fires early when dropNextNs moved later after it was armed.
	// lockedEnqueueAdvance does no work then, so re-arm here or no timer
	// would be left for a stalled queue.
	s.q.lockedEnsureDropTimer()
	s.lockedObserveLengths()
	s.lockedObserveDropping()
	return s.droppedValues(dropped)
}

func (s *Snake[T]) lockedStartInitialTargetShadow(req *Request[T]) {
	if !req.isDroppable() ||
		req.codelqElem == nil ||
		s.q.droppableLen != 1 ||
		s.initialTargetShadow.active ||
		s.initialTargetShadow.waitingForDrain ||
		s.mode() != ModeShadow {
		return
	}
	startedAtNs := req.codelqEnqueuedAtNs
	nowNs := s.clockFunc()
	if s.initialTargetShadow.start(startedAtNs) {
		s.lockedScheduleShadowTimer(
			max(startedAtNs+initialTargetShadowMaxIntervalNs-nowNs, 0),
		)
	}
}

func (s *Snake[T]) lockedObserveInitialTargetShadow(sojournNs *int64) {
	if !s.initialTargetShadow.active && !s.initialTargetShadow.waitingForDrain {
		return
	}
	if s.mode() != ModeShadow {
		s.lockedLeaveInitialTargetShadow(s.clockFunc())
		return
	}
	s.lockedObserveInitialTargetShadowAt(s.clockFunc(), sojournNs)
}

func (s *Snake[T]) lockedObserveInitialTargetShadowAt(nowNs int64, sojournNs *int64) {
	if !s.initialTargetShadow.active && !s.initialTargetShadow.waitingForDrain {
		return
	}
	outcome := s.initialTargetShadow.observe(
		nowNs,
		sojournNs,
		s.q.droppableLen == 0,
	)
	if outcome.completed {
		s.initialTargetShadowRequired.Add(initialTargetShadowMetricValueMs(outcome.requiredTargetNs))
		s.lockedStopShadowTimer()
	}
}

func (s *Snake[T]) lockedLeaveInitialTargetShadow(nowNs int64) {
	if !s.initialTargetShadow.active && !s.initialTargetShadow.waitingForDrain {
		return
	}

	if s.initialTargetShadow.active &&
		(s.q.droppableLen == 0 ||
			nowNs >= s.initialTargetShadow.startedAtNs+initialTargetShadowMaxIntervalNs) {
		s.lockedObserveInitialTargetShadowAt(nowNs, nil)
		s.initialTargetShadow.reset(false)
		return
	}

	if s.initialTargetShadow.active {
		s.initialTargetShadowCensored.Add(1)
	}
	s.initialTargetShadow.reset(false)
	s.lockedStopShadowTimer()
}

func (s *Snake[T]) lockedScheduleShadowTimer(delayNs int64) {
	if s.shadowTimerArmed {
		return
	}
	s.shadowTimerArmed = true
	if s.cfg.ShadowTimerFired != nil {
		s.shadowTimer = time.AfterFunc(time.Duration(delayNs)*time.Nanosecond, s.cfg.ShadowTimerFired)
	}
}

func (s *Snake[T]) lockedStopShadowTimer() {
	if !s.shadowTimerArmed {
		return
	}
	s.shadowTimerArmed = false
	if s.shadowTimer != nil {
		s.shadowTimer.Stop()
	}
}

func (s *Snake[T]) LockedShadowTimerFired() {
	if !s.shadowTimerArmed {
		return
	}
	s.shadowTimerArmed = false
	s.lockedObserveInitialTargetShadow(nil)
}
