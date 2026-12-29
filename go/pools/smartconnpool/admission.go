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
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// AdmissionConfig limits how many borrowed connections may run at once with
// a token, separately from the pool's capacity. A borrowed connection either
// holds a token or has escaped to the long lane, where it counts only against
// capacity.
type AdmissionConfig struct {
	Enabled bool
	// Toggleable creates the admission state even when Enabled is false, so
	// SetAdmissionEnabled can turn admission on and off at runtime.
	Toggleable bool
	// Tokens is the initial token limit.
	Tokens int64
	// LongLane is the most escaped connections the pool allows at once.
	LongLane int64
	// StallTimer turns the stall timer on: a query armed with StartStallTimer
	// escapes its connection once it has run StallMultiple times the calm mean.
	StallTimer bool
	// StallMultiple is how many calm means an armed query runs before its
	// stall timer fires.
	StallMultiple float64
	// MeanDecay is the time constant of the calm mean. 0 makes the calm mean
	// the latest calm sample.
	MeanDecay time.Duration
	// MeanSeed is the calm mean before the first calm sample.
	MeanSeed time.Duration
	// EscapeBackstop refuses escapes while mysqld's runnable threads are at
	// least EscapeBackstop times GOMAXPROCS. 0 turns the backstop off.
	// mysqld's runnable threads are the host's, from /proc/loadavg, minus the
	// host's mean runnable threads outside mysqld over the last second,
	// measured once admission is enabled with a backstop above 0. Until it
	// has been measured, and with no mysqld process in view or
	// /proc/schedstat unreadable, they are the host's. /proc/loadavg counts
	// the whole host, not this process's cgroup, while GOMAXPROCS follows the
	// cgroup CPU limit, so in a CPU-limited container on a larger host the
	// backstop refuses more escapes than the container's own load warrants.
	// Tablets run vttablet directly on their hosts, where the two agree.
	// GOMAXPROCS is read when the pool is created, when admission is enabled,
	// and when the backstop is set.
	EscapeBackstop float64
	// Runnable returns the runnable thread count the backstop compares, or
	// false when it can't be read. nil reads mysqld's, as EscapeBackstop
	// describes.
	Runnable func() (int64, bool)
}

const (
	holdNone int32 = iota
	holdToken
	holdEscaped
)

type admission struct {
	enabled  atomic.Bool
	limit    atomic.Int64
	inUse    atomic.Int64
	longLane atomic.Int64
	escaped  atomic.Int64

	stall stallState

	escapes       atomic.Int64
	strandedNs    atomic.Int64
	attempts      atomic.Int64
	admitting     atomic.Int64
	connectFailed atomic.Bool
	strandedSince time.Time
	lastAttempts  int64
}

func newAdmission(config AdmissionConfig) *admission {
	if !config.Enabled && !config.Toggleable {
		return nil
	}
	a := &admission{}
	a.enabled.Store(config.Enabled)
	a.limit.Store(max(config.Tokens, 0))
	a.longLane.Store(max(config.LongLane, 0))
	a.stall.init(config)
	a.startBaseline()
	return a
}

// startBaseline starts measuring the runnable threads outside mysqld once
// admission is on with a backstop that reads them, so the measurement is
// ready before the first escape.
func (a *admission) startBaseline() {
	if a.stall.measureBaseline && a.enabled.Load() && a.stall.backstopOn() {
		startRunnableBaseline()
	}
}

// admissionOn reports whether borrows currently need a token.
func (pool *ConnPool[C]) admissionOn() bool {
	return pool.admission != nil && pool.admission.enabled.Load()
}

// acquireHold takes a token when admission is on. It returns false when
// admission is on and no token is free.
func (pool *ConnPool[C]) acquireHold() (int32, bool) {
	if !pool.admissionOn() {
		return holdNone, true
	}
	if pool.admission.tryAcquire() {
		return holdToken, true
	}
	return holdNone, false
}

func (a *admission) tryAcquire() bool {
	for {
		n := a.inUse.Load()
		if n >= a.limit.Load() {
			return false
		}
		if a.inUse.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// AdmissionEnabled reports whether this pool gates borrows with tokens.
func (pool *ConnPool[C]) AdmissionEnabled() bool {
	return pool.admissionOn()
}

// SetAdmissionEnabled turns admission on or off. It fails when the pool was
// created without admission state, or when turning it on with a token limit of
// 0. Connections borrowed while admission was off hold no token and don't
// count against the limit; turning it off serves every waiter queued for a
// token that capacity allows. Connection returns already in progress when it
// changes finish under the old setting, so a few borrows right after enabling
// may hold no token.
func (pool *ConnPool[C]) SetAdmissionEnabled(enabled bool) error {
	a := pool.admission
	if a == nil {
		return errors.New("admission is not available on this pool")
	}
	if enabled && a.limit.Load() == 0 {
		return errors.New("admission token limit must be > 0 to enable admission")
	}
	if enabled {
		a.stall.refreshProcs()
	}
	a.enabled.Store(enabled)
	a.startBaseline()
	pool.admitWaiters()
	return nil
}

// AdmissionTokenLimit returns the current token limit.
func (pool *ConnPool[C]) AdmissionTokenLimit() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.limit.Load()
}

// AdmissionTokensInUse returns how many borrowed connections hold a token.
func (pool *ConnPool[C]) AdmissionTokensInUse() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.inUse.Load()
}

// AdmissionLongLaneLimit returns the most escaped connections allowed at once.
func (pool *ConnPool[C]) AdmissionLongLaneLimit() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.longLane.Load()
}

// AdmissionLongLaneInUse returns how many borrowed connections have escaped.
func (pool *ConnPool[C]) AdmissionLongLaneInUse() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.escaped.Load()
}

// AdmissionEscapes returns how many connections have escaped since the pool was created.
func (pool *ConnPool[C]) AdmissionEscapes() int64 {
	if pool.admission == nil {
		return 0
	}
	return pool.admission.escapes.Load()
}

// AdmissionStrandedWaitTime returns the total time waiters were left queued
// while a token and a connection were both free and nothing was serving them.
func (pool *ConnPool[C]) AdmissionStrandedWaitTime() time.Duration {
	if pool.admission == nil {
		return 0
	}
	return time.Duration(pool.admission.strandedNs.Load())
}

// SetAdmissionTokenLimit changes the token limit. Lowering it below the tokens
// in use lets them drain as their holders return; raising it serves waiters.
func (pool *ConnPool[C]) SetAdmissionTokenLimit(limit int64) {
	if pool.admission == nil {
		return
	}
	pool.admission.limit.Store(max(limit, 0))
	pool.admitWaiters()
}

// SetAdmissionLongLane changes the most escaped connections allowed at once.
func (pool *ConnPool[C]) SetAdmissionLongLane(limit int64) {
	if pool.admission == nil {
		return
	}
	pool.admission.longLane.Store(max(limit, 0))
}

// Escape moves a borrowed connection that holds a token to the long lane: it
// gives its token back and keeps its connection, which then counts only
// against capacity. It returns false, and the connection keeps its token, when
// admission is off, the connection holds no token, the long lane is full, or
// the host is over the escape backstop. Only the borrower may call it, before
// Recycle or Taint. The one other caller is the stall timer the borrower arms
// with StartStallTimer, which escapes the connection from its own goroutine
// only until the borrower's StopStallTimer returns.
func (dbc *Pooled[C]) Escape() bool {
	pool := dbc.pool
	if dbc.escape(pool) != escapeOK {
		return false
	}
	pool.admitWaiters()
	return true
}

// escape is Escape from pool, the pool dbc was borrowed from, without serving
// the waiters the freed token can admit. It returns escapeOK, or the reason it
// refused. The stall timer passes the pool it captured when it was armed, so
// it never reads dbc.pool, which Taint clears.
func (dbc *Pooled[C]) escape(pool *ConnPool[C]) escapeResult {
	if pool == nil || !pool.admissionOn() {
		return refusedAdmissionOff
	}
	if dbc.hold.Load() != holdToken {
		return refusedNoToken
	}
	a := pool.admission
	if a.escaped.Load() >= a.longLane.Load() {
		return refusedLongLaneFull
	}
	if a.stall.overBackstop() {
		return refusedBackstop
	}
	for {
		n := a.escaped.Load()
		if n >= a.longLane.Load() {
			return refusedLongLaneFull
		}
		if a.escaped.CompareAndSwap(n, n+1) {
			break
		}
	}
	if !dbc.hold.CompareAndSwap(holdToken, holdEscaped) {
		a.escaped.Add(-1)
		return refusedNoToken
	}
	a.escapes.Add(1)
	a.inUse.Add(-1)
	return escapeOK
}

func (pool *ConnPool[C]) releaseHold(hold int32) {
	switch hold {
	case holdToken:
		pool.admission.inUse.Add(-1)
	case holdEscaped:
		pool.admission.escaped.Add(-1)
	default:
		return
	}
	pool.admitWaiters()
}

// closedBorrowed accounts for a borrowed connection that was closed instead of
// returned. Its freed capacity can serve an admission waiter even when it held
// no token, as a connection borrowed before admission was turned on does.
func (pool *ConnPool[C]) closedBorrowed(hold int32) {
	pool.closedConn()
	pool.freedCapacity(hold)
}

// freedCapacity releases hold after a connection slot was given back.
func (pool *ConnPool[C]) freedCapacity(hold int32) {
	if hold != holdNone {
		pool.releaseHold(hold)
	} else if pool.admissionOn() {
		pool.admitWaiters()
	}
}

// markBorrowed records a borrow. Idle connections hold nothing, so only a
// token needs storing.
func (pool *ConnPool[C]) markBorrowed(conn *Pooled[C], hold int32) {
	pool.borrowed.Add(1)
	if hold != holdNone {
		conn.hold.Store(hold)
	}
}

// handToWaiter gives conn to a waiter along with hold, which is stored before
// the handoff so the waiter reads it back.
func (pool *ConnPool[C]) handToWaiter(conn *Pooled[C], hold int32) bool {
	if hold != holdNone {
		conn.hold.Store(hold)
	}
	if pool.wait.tryReturnConn(conn) {
		return true
	}
	if hold != holdNone {
		conn.hold.Store(holdNone)
	}
	return false
}

// returnAdmitted returns a connection while admission is on. A token holder
// hands its token and connection straight to a waiter; otherwise the
// connection goes back to the idle stacks and its hold is released.
func (pool *ConnPool[C]) returnAdmitted(conn *Pooled[C], hold int32) {
	a := pool.admission
	if hold == holdToken && a.inUse.Load() <= a.limit.Load() && pool.handToWaiter(conn, holdToken) {
		return
	}
	pool.pushIdle(conn)
	if hold == holdNone {
		// Borrowed while admission was off, so there is no hold to release,
		// but the connection is now free for a waiter.
		pool.admitWaiters()
		return
	}
	pool.releaseHold(hold)
}

func (pool *ConnPool[C]) obtainForWaiter() (*Pooled[C], error) {
	if conn := pool.pop(&pool.clean); conn != nil {
		return conn, nil
	}
	if conn := pool.getFromSettingsStack(nil); conn != nil {
		return conn, nil
	}
	// Using context.Background() is fine since MySQL connection already enforces
	// a connect timeout via the `db_connect_timeout_ms` config param.
	return pool.getNew(context.Background())
}

func (pool *ConnPool[C]) connectionObtainable() bool {
	return pool.hasIdleConnection() || pool.active.Load() < pool.capacity.Load()
}

// admitWaiters hands free tokens, each with an idle or new connection, to
// waiters until it runs out of waiters, tokens, or connections. Every change
// that can free a token or a connection, and every new waiter, calls it after
// publishing that change, so one of the two sides always sees the other.
// While admission is off it hands out connections without tokens, which
// serves the waiters still queued when admission was turned off.
func (pool *ConnPool[C]) admitWaiters() {
	a := pool.admission
	if a == nil {
		return
	}
	for pool.wait.shouldTryReturnConn() {
		hold, ok := pool.acquireHold()
		if !ok {
			return
		}
		admitted := hold == holdToken
		if admitted {
			a.admitting.Add(1)
			a.attempts.Add(1)
		}
		conn, err := pool.obtainForWaiter()
		if conn == nil {
			if admitted {
				a.inUse.Add(-1)
				a.admitting.Add(-1)
			}
			if err != nil {
				a.connectFailed.Store(true)
				if !pool.hasIdleConnection() {
					return
				}
			} else if !pool.connectionObtainable() {
				return
			}
			continue
		}
		conn.timeUsed.update()
		handed := pool.handToWaiter(conn, hold)
		if !handed {
			pool.pushIdle(conn)
		}
		if admitted {
			if !handed {
				a.inUse.Add(-1)
			}
			a.admitting.Add(-1)
		}
	}
}

func (pool *ConnPool[C]) strandedNow() bool {
	a := pool.admission
	return a.admitting.Load() == 0 &&
		pool.wait.shouldTryReturnConn() &&
		a.inUse.Load() < a.limit.Load() &&
		pool.connectionObtainable()
}

// checkStranded runs on the expire worker. Waiters are stranded when a token
// and a connection are free, nothing is admitting, and no admission was
// attempted since the last check. It records the stranded time, then serves
// them. If a connect failed since the last check it only retries, since the
// wait is not stranded.
func (pool *ConnPool[C]) checkStranded(now time.Time) {
	a := pool.admission
	failed := a.connectFailed.Swap(false)
	if !pool.strandedNow() {
		a.strandedSince = time.Time{}
		return
	}
	if failed {
		a.strandedSince = time.Time{}
		pool.admitWaiters()
		return
	}
	attempts := a.attempts.Load()
	if a.strandedSince.IsZero() || attempts != a.lastAttempts {
		a.strandedSince = now
		a.lastAttempts = attempts
		return
	}
	a.strandedNs.Add(now.Sub(a.strandedSince).Nanoseconds())
	a.strandedSince = now
	pool.admitWaiters()
	a.lastAttempts = a.attempts.Load()
}
