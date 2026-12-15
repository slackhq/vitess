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

import (
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// escapeResult is escapeOK, or the reason an escape was refused.
type escapeResult int

const (
	escapeOK escapeResult = iota - 1
	refusedLongLaneFull
	refusedBackstop
	// refusedLock is for refusing to escape a query other queries wait on for
	// a lock. Telling which mysqld thread runs each connection's query is not
	// built yet, so nothing refuses for it.
	refusedLock
	refusedAdmissionOff
	refusedNoToken
	numEscapeRefusals
)

// escapeRefusalReasons are the Reason labels of AdmissionEscapeRefusals.
var escapeRefusalReasons = [numEscapeRefusals]string{
	refusedLongLaneFull: "long_lane_full",
	refusedBackstop:     "backstop",
	refusedLock:         "lock",
	refusedAdmissionOff: "admission_off",
	refusedNoToken:      "no_token",
}

// stallTimer is a borrowed connection's stall timer. armed, gen and timer
// change only under mu, and the timer's callback escapes the connection or
// re-arms only while holding mu with armed set and gen unchanged since
// StartStallTimer, so once StopStallTimer returns no callback can escape the
// connection.
type stallTimer struct {
	mu    sync.Mutex
	armed bool
	gen   uint64
	timer *time.Timer
}

// stallState is a pool's stall timer settings, calm mean and escape backstop.
type stallState struct {
	on       atomic.Bool
	multiple atomic.Uint64 // float64 bits
	backstop atomic.Uint64 // float64 bits
	runnable func() (int64, bool)

	decayNs float64
	epoch   time.Time
	meanNs  atomic.Uint64 // float64 bits
	// lastNs is when the latest calm sample was taken, in ns since epoch.
	lastNs  atomic.Int64
	samples atomic.Int64

	fires    atomic.Int64
	refusals [numEscapeRefusals]atomic.Int64
}

func (s *stallState) init(config AdmissionConfig) {
	s.on.Store(config.StallTimer)
	s.setMultiple(config.StallMultiple)
	s.setBackstop(config.EscapeBackstop)
	s.runnable = config.Runnable
	if s.runnable == nil {
		s.runnable = hostRunnable
	}
	s.decayNs = float64(max(config.MeanDecay, 0))
	s.epoch = time.Now()
	s.meanNs.Store(math.Float64bits(float64(max(config.MeanSeed, 0))))
}

func (s *stallState) setMultiple(multiple float64) {
	if multiple > 0 {
		s.multiple.Store(math.Float64bits(multiple))
	}
}

func (s *stallState) setBackstop(backstop float64) {
	if backstop >= 0 {
		s.backstop.Store(math.Float64bits(backstop))
	}
}

// deadline is how long an armed query runs before its stall timer fires.
func (s *stallState) deadline() time.Duration {
	return time.Duration(math.Float64frombits(s.multiple.Load()) * math.Float64frombits(s.meanNs.Load()))
}

// sample folds a calm query's time into the calm mean, weighted by the time
// since the previous calm sample: alpha = 1 - exp(-dt/MeanDecay).
// Concurrent samples each take the part of dt since the one before them.
func (s *stallState) sample(elapsed time.Duration) {
	now := int64(time.Since(s.epoch))
	var dt int64
	for {
		last := s.lastNs.Load()
		if now <= last {
			break
		}
		if s.lastNs.CompareAndSwap(last, now) {
			dt = now - last
			break
		}
	}
	alpha := 1.0
	if s.decayNs > 0 {
		alpha = -math.Expm1(-float64(dt) / s.decayNs)
	}
	if alpha > 0 {
		x := float64(elapsed)
		for {
			old := s.meanNs.Load()
			mean := math.Float64frombits(old)
			if s.meanNs.CompareAndSwap(old, math.Float64bits(mean+alpha*(x-mean))) {
				break
			}
		}
	}
	s.samples.Add(1)
}

// overBackstop reports whether the host's runnable threads are at least the
// escape backstop times GOMAXPROCS. A runnable count that can't be read is
// never over it.
func (s *stallState) overBackstop() bool {
	backstop := math.Float64frombits(s.backstop.Load())
	if backstop <= 0 {
		return false
	}
	runnable, ok := s.runnable()
	return ok && float64(runnable) >= backstop*float64(runtime.GOMAXPROCS(0))
}

// AdmissionStallTimer reports whether the stall timer is on.
func (pool *ConnPool[C]) AdmissionStallTimer() bool {
	return pool.admission != nil && pool.admission.stall.on.Load()
}

// SetAdmissionStallTimer turns the stall timer on or off. Turning it off
// keeps timers already armed from escaping their connections.
func (pool *ConnPool[C]) SetAdmissionStallTimer(on bool) {
	if pool.admission == nil {
		return
	}
	pool.admission.stall.on.Store(on)
}

// AdmissionStallMultiple returns how many calm means an armed query runs
// before its stall timer fires.
func (pool *ConnPool[C]) AdmissionStallMultiple() float64 {
	if pool.admission == nil {
		return 0
	}
	return math.Float64frombits(pool.admission.stall.multiple.Load())
}

// SetAdmissionStallMultiple changes the stall multiple for timers armed from
// now on. It ignores a multiple that isn't > 0.
func (pool *ConnPool[C]) SetAdmissionStallMultiple(multiple float64) {
	if pool.admission == nil {
		return
	}
	pool.admission.stall.setMultiple(multiple)
}

// AdmissionEscapeBackstop returns the escape backstop: escapes are refused
// while the host's runnable threads are at least this many times GOMAXPROCS.
// 0 means no backstop.
func (pool *ConnPool[C]) AdmissionEscapeBackstop() float64 {
	if pool.admission == nil {
		return 0
	}
	return math.Float64frombits(pool.admission.stall.backstop.Load())
}

// SetAdmissionEscapeBackstop changes the escape backstop. 0 turns it off; it
// ignores a negative backstop.
func (pool *ConnPool[C]) SetAdmissionEscapeBackstop(backstop float64) {
	if pool.admission == nil {
		return
	}
	pool.admission.stall.setBackstop(backstop)
}

// AdmissionCalmMean returns the time-decayed mean time of the queries
// sampled while the pool was calm.
func (pool *ConnPool[C]) AdmissionCalmMean() time.Duration {
	if pool.admission == nil {
		return 0
	}
	return time.Duration(math.Float64frombits(pool.admission.stall.meanNs.Load()))
}

// AdmissionCalmSamples returns how many query times were sampled into the
// calm mean.
func (pool *ConnPool[C]) AdmissionCalmSamples() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.stall.samples.Load()
}

// AdmissionStallTimerFires returns how many times a stall timer fired while
// the stall timer was on; each fire escapes its connection or is refused.
func (pool *ConnPool[C]) AdmissionStallTimerFires() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.stall.fires.Load()
}

// AdmissionEscapeRefusals returns how many stall timer fires could not escape
// their connection, by reason.
func (pool *ConnPool[C]) AdmissionEscapeRefusals() map[string]int64 {
	refusals := make(map[string]int64, numEscapeRefusals)
	for reason, label := range escapeRefusalReasons {
		if pool.admission != nil {
			refusals[label] = pool.admission.stall.refusals[reason].Load()
		} else {
			refusals[label] = 0
		}
	}
	return refusals
}

// StartStallTimer arms a timer for a query the borrower is about to run on
// dbc: once the query has run the stall multiple times the calm mean, the
// timer escapes dbc. When the escape is refused, dbc keeps its token and the
// timer re-arms for another deadline. It arms nothing and returns false when
// the stall timer is off, admission is off, or dbc holds no token. After it
// returns true, the borrower must call StopStallTimer as soon as the query
// returns, and before it arms another query, Recycles or Taints dbc.
func (dbc *Pooled[C]) StartStallTimer() bool {
	pool := dbc.pool
	if pool == nil || pool.admission == nil {
		return false
	}
	st := &pool.admission.stall
	if !st.on.Load() || !pool.admissionOn() || dbc.hold.Load() != holdToken {
		return false
	}
	deadline := st.deadline()
	if deadline <= 0 {
		return false
	}
	s := dbc.stall
	if s == nil {
		s = &stallTimer{}
		dbc.stall = s
	}
	s.mu.Lock()
	s.gen++
	gen := s.gen
	s.armed = true
	s.timer = time.AfterFunc(deadline, func() { dbc.stalled(s, gen) })
	s.mu.Unlock()
	return true
}

// StopStallTimer disarms the timer StartStallTimer armed. A callback already
// escaping dbc finishes first; once StopStallTimer returns, no callback can
// escape dbc, so the borrower may Recycle or Taint it.
func (dbc *Pooled[C]) StopStallTimer() {
	s := dbc.stall
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.armed {
		s.armed = false
		s.timer.Stop()
	}
	s.timer = nil
	s.mu.Unlock()
}

// stalled runs when the timer armed as gen fires. It acts only if that query
// is still running; a callback that lost the race with StopStallTimer, or
// fires after dbc was armed again, finds armed cleared or gen moved on. A
// refused escape re-arms with the same gen, since this timer has fired.
func (dbc *Pooled[C]) stalled(s *stallTimer, gen uint64) {
	pool := dbc.pool
	st := &pool.admission.stall
	s.mu.Lock()
	if !s.armed || s.gen != gen {
		s.mu.Unlock()
		return
	}
	if !st.on.Load() {
		s.armed = false
		s.mu.Unlock()
		return
	}
	st.fires.Add(1)
	result := dbc.escape()
	if result == escapeOK {
		s.armed = false
		s.mu.Unlock()
		pool.admitWaiters()
		return
	}
	st.refusals[result].Add(1)
	deadline := st.deadline()
	if result == refusedNoToken || deadline <= 0 {
		s.armed = false
	} else {
		s.timer = time.AfterFunc(deadline, func() { dbc.stalled(s, gen) })
	}
	s.mu.Unlock()
}

// RecordQueryTime samples the time of a query the borrower ran on dbc into
// the pool's calm mean, when dbc still holds a token and the pool is calm:
// fewer connections in flight, holding a token or escaped, than the token
// limit, and nobody waiting. The token limit stands in for a measured floor
// of how many queries the host runs without queueing, which doesn't exist
// yet. The borrower calls it after StopStallTimer, so an escaped query isn't
// sampled.
func (dbc *Pooled[C]) RecordQueryTime(elapsed time.Duration) {
	pool := dbc.pool
	if pool == nil || !pool.admissionOn() || dbc.hold.Load() != holdToken {
		return
	}
	a := pool.admission
	if a.inUse.Load()+a.escaped.Load() >= a.limit.Load() || pool.wait.numWaiting() != 0 {
		return
	}
	a.stall.sample(elapsed)
}
