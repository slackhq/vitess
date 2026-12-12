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
	"sync/atomic"
	"time"
)

// AdmissionConfig limits how many borrowed connections may run at once with
// a token, separately from the pool's capacity. A borrowed connection either
// holds a token or has escaped to the long lane, where it counts only against
// capacity.
type AdmissionConfig struct {
	Enabled bool
	// Tokens is the initial token limit.
	Tokens int64
	// LongLane is the most escaped connections the pool allows at once.
	LongLane int64
}

const (
	holdNone int32 = iota
	holdToken
	holdEscaped
)

type admission struct {
	limit    atomic.Int64
	inUse    atomic.Int64
	longLane atomic.Int64
	escaped  atomic.Int64

	escapes       atomic.Int64
	strandedNs    atomic.Int64
	attempts      atomic.Int64
	admitting     atomic.Int64
	connectFailed atomic.Bool
	strandedSince time.Time
	lastAttempts  int64
}

func newAdmission(config AdmissionConfig) *admission {
	if !config.Enabled {
		return nil
	}
	a := &admission{}
	a.limit.Store(max(config.Tokens, 0))
	a.longLane.Store(max(config.LongLane, 0))
	return a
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
	return pool.admission != nil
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
// admission is off, the connection holds no token, or the long lane is full.
// Only the borrower may call it, before Recycle or Taint.
func (dbc *Pooled[C]) Escape() bool {
	pool := dbc.pool
	if pool == nil || pool.admission == nil || dbc.hold.Load() != holdToken {
		return false
	}
	a := pool.admission
	for {
		n := a.escaped.Load()
		if n >= a.longLane.Load() {
			return false
		}
		if a.escaped.CompareAndSwap(n, n+1) {
			break
		}
	}
	if !dbc.hold.CompareAndSwap(holdToken, holdEscaped) {
		a.escaped.Add(-1)
		return false
	}
	a.escapes.Add(1)
	pool.releaseHold(holdToken)
	return true
}

func (pool *ConnPool[C]) releaseTokenIfAdmitted() {
	if pool.admission != nil {
		pool.releaseHold(holdToken)
	}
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

func (pool *ConnPool[C]) markBorrowed(conn *Pooled[C]) {
	pool.borrowed.Add(1)
	if pool.admission != nil {
		conn.hold.Store(holdToken)
	}
}

// returnAdmitted returns a connection that was borrowed with admission on. A
// token holder hands its token and connection straight to a waiter; otherwise
// the connection goes back to the idle stacks and its hold is released.
func (pool *ConnPool[C]) returnAdmitted(conn *Pooled[C], hold int32) {
	a := pool.admission
	if hold == holdToken && a.inUse.Load() <= a.limit.Load() && pool.wait.tryReturnConn(conn) {
		return
	}
	pool.pushIdle(conn)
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
func (pool *ConnPool[C]) admitWaiters() {
	a := pool.admission
	if a == nil {
		return
	}
	for pool.wait.shouldTryReturnConn() {
		if !a.tryAcquire() {
			return
		}
		a.admitting.Add(1)
		a.attempts.Add(1)
		conn, err := pool.obtainForWaiter()
		if conn == nil {
			a.inUse.Add(-1)
			a.admitting.Add(-1)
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
		if pool.wait.tryReturnConn(conn) {
			a.admitting.Add(-1)
			continue
		}
		pool.pushIdle(conn)
		a.inUse.Add(-1)
		a.admitting.Add(-1)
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
