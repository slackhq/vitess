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
	"expvar"
	"math"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

type admissionTestPool struct {
	*ConnPool[*TestConn]
	state *TestState
}

func newAdmissionTestPool(t *testing.T, capacity, tokens, longLane int64, poolConfig PoolConfig) admissionTestPool {
	t.Helper()
	return openAdmissionTestPool(t, capacity, poolConfig, AdmissionConfig{Enabled: true, Tokens: tokens, LongLane: longLane})
}

func openAdmissionTestPool(t *testing.T, capacity int64, poolConfig PoolConfig, admission AdmissionConfig) admissionTestPool {
	t.Helper()
	state := &TestState{}
	pool := NewPool(&Config[*TestConn]{
		Capacity:   capacity,
		PoolName:   "ConnPool",
		PoolConfig: poolConfig,
		Admission:  admission,
	}).Open(newConnector(state), nil)
	t.Cleanup(func() {
		assert.Zero(t, pool.AdmissionStrandedWaitTime(), "stranded wait time")
		pool.Close()
		assert.Zero(t, pool.AdmissionTokensInUse(), "tokens in use after close")
		assert.Zero(t, pool.AdmissionLongLaneInUse(), "long lane in use after close")
	})
	return admissionTestPool{ConnPool: pool, state: state}
}

type getResult struct {
	conn *Pooled[*TestConn]
	err  error
}

func (p admissionTestPool) getAsync(ctx context.Context, setting *Setting) <-chan getResult {
	result := make(chan getResult, 1)
	go func() {
		conn, err := p.Get(ctx, setting)
		result <- getResult{conn: conn, err: err}
	}()
	return result
}

func (p admissionTestPool) mustGet(t *testing.T, setting *Setting) *Pooled[*TestConn] {
	t.Helper()
	conn, err := p.Get(t.Context(), setting)
	require.NoError(t, err)
	require.NotNil(t, conn)
	return conn
}

func (p admissionTestPool) waitForWaiters(t *testing.T, n int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return p.WaitersQueued() == n
	}, 5*time.Second, time.Millisecond)
}

func requireWaiting(t *testing.T, result <-chan getResult) {
	t.Helper()
	select {
	case r := <-result:
		require.FailNow(t, "expected Get to wait", "conn=%v err=%v", r.conn, r.err)
	case <-time.After(20 * time.Millisecond):
	}
}

func requireServed(t *testing.T, result <-chan getResult) *Pooled[*TestConn] {
	t.Helper()
	select {
	case r := <-result:
		require.NoError(t, r.err)
		require.NotNil(t, r.conn)
		assert.Equal(t, holdToken, r.conn.hold.Load())
		return r.conn
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Get did not return")
		return nil
	}
}

func TestAdmissionKeepsStacksAligned(t *testing.T) {
	assert.LessOrEqual(t, unsafe.Sizeof(ConnPool[*TestConn]{}), uintptr(512))
	for _, enabled := range []bool{false, true} {
		pool := NewPool(&Config[*TestConn]{
			Capacity:  1,
			Admission: AdmissionConfig{Enabled: enabled, Tokens: 1},
		})
		assert.Zero(t, uintptr(unsafe.Pointer(&pool.clean))%16)
		for i := range pool.settings {
			assert.Zero(t, uintptr(unsafe.Pointer(&pool.settings[i]))%16)
		}
	}
}

func TestAdmissionOff(t *testing.T) {
	var state TestState
	pool := NewPool(&Config[*TestConn]{Capacity: 1}).Open(newConnector(&state), nil)
	defer pool.Close()

	assert.False(t, pool.AdmissionEnabled())
	pool.SetAdmissionTokenLimit(5)
	pool.SetAdmissionLongLane(5)
	assert.Zero(t, pool.AdmissionTokenLimit())
	assert.Zero(t, pool.AdmissionLongLaneLimit())

	conn, err := pool.Get(t.Context(), nil)
	require.NoError(t, err)
	assert.False(t, conn.Escape())
	assert.Equal(t, holdNone, conn.hold.Load())
	assert.Zero(t, pool.AdmissionTokensInUse())

	result := make(chan *Pooled[*TestConn], 1)
	go func() {
		waiter, err := pool.Get(t.Context(), nil)
		assert.NoError(t, err)
		result <- waiter
	}()
	require.Eventually(t, func() bool { return pool.WaitersQueued() == 1 }, 5*time.Second, time.Millisecond)
	conn.Recycle()
	waiter := <-result
	assert.Same(t, conn, waiter)
	waiter.Recycle()
	assert.Zero(t, pool.AdmissionEscapes())
	assert.Error(t, pool.SetAdmissionEnabled(true))
}

func newToggleableTestPool(t *testing.T, capacity, tokens int64, enabled bool) admissionTestPool {
	t.Helper()
	state := &TestState{}
	pool := NewPool(&Config[*TestConn]{
		Capacity:  capacity,
		PoolName:  "ConnPool",
		Admission: AdmissionConfig{Enabled: enabled, Toggleable: true, Tokens: tokens, LongLane: 1},
	}).Open(newConnector(state), nil)
	t.Cleanup(func() {
		pool.Close()
		assert.Zero(t, pool.AdmissionTokensInUse(), "tokens in use after close")
		assert.Zero(t, pool.AdmissionLongLaneInUse(), "long lane in use after close")
	})
	return admissionTestPool{ConnPool: pool, state: state}
}

func TestAdmissionToggle(t *testing.T) {
	t.Run("off until enabled", func(t *testing.T) {
		p := newToggleableTestPool(t, 4, 1, false)
		assert.False(t, p.AdmissionEnabled())
		a := p.mustGet(t, nil)
		b := p.mustGet(t, nil)
		assert.Equal(t, holdNone, a.hold.Load())
		assert.Zero(t, p.AdmissionTokensInUse())
		assert.False(t, a.Escape())
		a.Recycle()
		b.Recycle()
	})

	t.Run("enable needs tokens", func(t *testing.T) {
		p := newToggleableTestPool(t, 4, 0, false)
		require.Error(t, p.SetAdmissionEnabled(true))
		assert.False(t, p.AdmissionEnabled())
		p.SetAdmissionTokenLimit(1)
		require.NoError(t, p.SetAdmissionEnabled(true))
		assert.True(t, p.AdmissionEnabled())
	})

	t.Run("enabling counts only new borrows", func(t *testing.T) {
		p := newToggleableTestPool(t, 4, 1, false)
		untracked := p.mustGet(t, nil)
		require.NoError(t, p.SetAdmissionEnabled(true))

		holder := p.mustGet(t, nil)
		assert.Equal(t, holdToken, holder.hold.Load())
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())

		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		untracked.Recycle()
		requireWaiting(t, waiting)
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())

		holder.Recycle()
		requireServed(t, waiting).Recycle()
		assert.Zero(t, p.AdmissionTokensInUse())
	})

	t.Run("disabling serves waiters", func(t *testing.T) {
		p := newToggleableTestPool(t, 4, 1, true)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)

		require.NoError(t, p.SetAdmissionEnabled(false))
		var served *Pooled[*TestConn]
		select {
		case r := <-waiting:
			require.NoError(t, r.err)
			served = r.conn
		case <-time.After(5 * time.Second):
			require.FailNow(t, "Get did not return after disabling admission")
		}
		assert.Equal(t, holdNone, served.hold.Load())
		assert.EqualValues(t, 1, p.AdmissionTokensInUse(), "the holder keeps its token")

		holder.Recycle()
		assert.Zero(t, p.AdmissionTokensInUse())
		served.Recycle()
	})

	t.Run("closing a conn borrowed while off serves a waiter", func(t *testing.T) {
		p := newToggleableTestPool(t, 2, 2, false)
		untracked := p.mustGet(t, nil)
		require.NoError(t, p.SetAdmissionEnabled(true))
		holder := p.mustGet(t, nil)

		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		p.state.chaos.failConnects.Store(1)
		untracked.Taint()
		assert.Zero(t, p.WaitersQueued(), "the freed capacity did not serve the waiter")
		requireServed(t, waiting).Recycle()
		holder.Recycle()
		assert.Zero(t, p.AdmissionStrandedWaitTime())
	})

	t.Run("token holder returning after disable serves a waiter", func(t *testing.T) {
		p := newToggleableTestPool(t, 1, 1, true)
		holder := p.mustGet(t, nil)
		require.NoError(t, p.SetAdmissionEnabled(false))
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)

		holder.Recycle()
		select {
		case r := <-waiting:
			require.NoError(t, r.err)
			assert.Same(t, holder, r.conn)
			assert.Equal(t, holdNone, r.conn.hold.Load())
			r.conn.Recycle()
		case <-time.After(5 * time.Second):
			require.FailNow(t, "Get did not return")
		}
		assert.Zero(t, p.AdmissionTokensInUse())
	})

	t.Run("disabling releases escaped holds on return", func(t *testing.T) {
		p := newToggleableTestPool(t, 4, 1, true)
		holder := p.mustGet(t, nil)
		require.True(t, holder.Escape())
		require.NoError(t, p.SetAdmissionEnabled(false))
		assert.EqualValues(t, 1, p.AdmissionLongLaneInUse())
		holder.Recycle()
		assert.Zero(t, p.AdmissionLongLaneInUse())
	})
}

func TestAdmissionGatesBorrowPaths(t *testing.T) {
	t.Run("new connection", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 1, 1, nil)
		holder := p.mustGet(t, nil)
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())
		assert.EqualValues(t, 1, p.Active())

		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		assert.EqualValues(t, 1, p.Active(), "a borrow without a token opened a connection")

		holder.Recycle()
		requireServed(t, waiting).Recycle()
	})

	t.Run("clean stack", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 2, 1, nil)
		holder := p.mustGet(t, nil)
		idle := p.mustGet(t, nil)
		idle.Recycle()
		p.SetAdmissionTokenLimit(1)
		require.NotNil(t, p.clean.Peek())

		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		assert.Same(t, idle, p.clean.Peek(), "a borrow without a token took an idle connection")

		holder.Recycle()
		requireServed(t, waiting).Recycle()
		assert.EqualValues(t, 2, p.Active())
	})

	t.Run("setting stacks", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 2, 1, nil)
		holder := p.mustGet(t, nil)
		idle := p.mustGet(t, sFoo)
		idle.Recycle()
		p.SetAdmissionTokenLimit(1)
		stack := &p.settings[sFoo.bucket&stackMask]
		require.Same(t, idle, stack.Peek())

		clean := p.getAsync(t.Context(), nil)
		withSetting := p.getAsync(t.Context(), sBar)
		p.waitForWaiters(t, 2)
		assert.Same(t, idle, stack.Peek(), "a borrow without a token took a connection with a setting")
		assert.EqualValues(t, 2, p.Active())

		p.SetAdmissionTokenLimit(3)
		first, second := requireServed(t, clean), requireServed(t, withSetting)
		assert.Nil(t, first.Conn.Setting())
		assert.Equal(t, sBar, second.Conn.Setting())
		assert.EqualValues(t, 3, p.AdmissionTokensInUse())
		first.Recycle()
		second.Recycle()
		holder.Recycle()
	})

	t.Run("handoff", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 1, 1, nil)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), sFoo)
		p.waitForWaiters(t, 1)

		holder.Recycle()
		served := requireServed(t, waiting)
		assert.Same(t, holder, served, "the returning holder passes its connection with its token")
		assert.Equal(t, sFoo, served.Conn.Setting())
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())
		assert.EqualValues(t, 1, p.Active())
		served.Recycle()
		assert.Zero(t, p.AdmissionTokensInUse())
	})
}

func TestAdmissionReleasesTokenOnFailedBorrow(t *testing.T) {
	t.Run("connect", func(t *testing.T) {
		p := newAdmissionTestPool(t, 2, 1, 1, nil)
		p.state.chaos.failConnect.Store(true)
		_, err := p.Get(t.Context(), nil)
		require.Error(t, err)
		assert.Zero(t, p.AdmissionTokensInUse())
		p.state.chaos.failConnect.Store(false)
		p.mustGet(t, nil).Recycle()
	})

	t.Run("apply setting", func(t *testing.T) {
		p := newAdmissionTestPool(t, 2, 1, 1, nil)
		p.state.chaos.failApply = true
		_, err := p.Get(t.Context(), sFoo)
		require.Error(t, err)
		assert.Zero(t, p.AdmissionTokensInUse())
		assert.Zero(t, p.InUse())
	})

	t.Run("cancelled waiter", func(t *testing.T) {
		p := newAdmissionTestPool(t, 2, 1, 1, nil)
		holder := p.mustGet(t, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := p.Get(ctx, nil)
		require.ErrorIs(t, err, ErrTimeout)
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())
		assert.Zero(t, p.WaitersQueued())
		holder.Recycle()
		assert.Zero(t, p.AdmissionTokensInUse())
	})

	t.Run("taint", func(t *testing.T) {
		p := newAdmissionTestPool(t, 2, 1, 1, nil)
		tainted := p.mustGet(t, nil)
		tainted.Taint()
		assert.Zero(t, p.AdmissionTokensInUse())
		assert.False(t, tainted.Escape())
		p.mustGet(t, nil).Recycle()
		tainted.Recycle()
	})
}

func TestAdmissionEscape(t *testing.T) {
	p := newAdmissionTestPool(t, 3, 1, 1, nil)

	escaped := p.mustGet(t, nil)
	require.True(t, escaped.Escape())
	assert.Equal(t, holdEscaped, escaped.hold.Load())
	assert.Zero(t, p.AdmissionTokensInUse())
	assert.EqualValues(t, 1, p.AdmissionLongLaneInUse())
	assert.EqualValues(t, 1, p.AdmissionEscapes())
	assert.EqualValues(t, 1, p.InUse(), "an escaped connection still counts against capacity")
	assert.False(t, escaped.Escape(), "a connection without a token cannot escape")

	holder := p.mustGet(t, nil)
	assert.False(t, holder.Escape(), "the long lane is full")
	assert.Equal(t, holdToken, holder.hold.Load())
	assert.EqualValues(t, 1, p.AdmissionTokensInUse())
	assert.EqualValues(t, 1, p.AdmissionLongLaneInUse())

	waiting := p.getAsync(t.Context(), nil)
	p.waitForWaiters(t, 1)
	escaped.Recycle()
	assert.Zero(t, p.AdmissionLongLaneInUse())
	requireWaiting(t, waiting)

	p.SetAdmissionLongLane(2)
	require.True(t, holder.Escape())
	served := requireServed(t, waiting)
	assert.Same(t, escaped, served, "the freed token takes the idle connection")
	assert.EqualValues(t, 2, p.Active())
	served.Recycle()
	holder.Recycle()
	assert.EqualValues(t, 2, p.AdmissionEscapes())
}

func TestAdmissionFreedTokenServesWaiter(t *testing.T) {
	t.Run("from idle stack", func(t *testing.T) {
		p := newAdmissionTestPool(t, 3, 2, 1, nil)
		holder := p.mustGet(t, nil)
		idle := p.mustGet(t, sFoo)
		idle.Recycle()
		p.SetAdmissionTokenLimit(1)

		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		require.True(t, holder.Escape())
		served := requireServed(t, waiting)
		assert.Same(t, idle, served)
		assert.Nil(t, served.Conn.Setting())
		assert.EqualValues(t, 2, p.Active())
		served.Recycle()
		holder.Recycle()
	})

	t.Run("from new connection", func(t *testing.T) {
		p := newAdmissionTestPool(t, 2, 1, 1, nil)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		require.True(t, holder.Escape())
		served := requireServed(t, waiting)
		assert.NotSame(t, holder, served)
		assert.EqualValues(t, 2, p.Active())
		served.Recycle()
		holder.Recycle()
	})

	t.Run("waits while the pool is at capacity", func(t *testing.T) {
		p := newAdmissionTestPool(t, 1, 1, 1, nil)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		require.True(t, holder.Escape())
		assert.Zero(t, p.AdmissionTokensInUse())
		requireWaiting(t, waiting)

		holder.Recycle()
		served := requireServed(t, waiting)
		assert.Same(t, holder, served)
		served.Recycle()
	})

	t.Run("capacity increase", func(t *testing.T) {
		p := newAdmissionTestPool(t, 1, 2, 1, nil)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		require.NoError(t, p.SetCapacity(t.Context(), 2))
		requireServed(t, waiting).Recycle()
		holder.Recycle()
	})
}

func TestAdmissionLimitChanges(t *testing.T) {
	t.Run("lowering drains holders", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 2, 1, nil)
		first := p.mustGet(t, nil)
		second := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)

		p.SetAdmissionTokenLimit(1)
		first.Recycle()
		assert.EqualValues(t, 1, p.AdmissionTokensInUse(), "a holder over the limit gives its token back")
		requireWaiting(t, waiting)

		second.Recycle()
		served := requireServed(t, waiting)
		assert.Same(t, second, served)
		assert.EqualValues(t, 1, p.AdmissionTokensInUse())
		served.Recycle()
	})

	t.Run("raising serves waiters", func(t *testing.T) {
		p := newAdmissionTestPool(t, 4, 0, 1, nil)
		first := p.getAsync(t.Context(), nil)
		second := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 2)
		assert.Zero(t, p.Active())

		p.SetAdmissionTokenLimit(2)
		requireServed(t, first).Recycle()
		requireServed(t, second).Recycle()
		assert.EqualValues(t, 2, p.AdmissionTokenLimit())
	})
}

func TestAdmissionSnakeModes(t *testing.T) {
	for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
		t.Run(string(mode), func(t *testing.T) {
			p := newAdmissionTestPool(t, 2, 1, 1, newMutableTestPoolConfig(mode))
			p.SetMaxWaiters(1)
			holder := p.mustGet(t, nil)

			results := make(chan getResult, 2)
			get := func() {
				conn, err := p.Get(t.Context(), nil)
				results <- getResult{conn: conn, err: err}
			}
			go get()
			p.waitForWaiters(t, 1)
			go get()
			waiters := 1
			if mode == loadshed.ModeEnabled {
				p.waitForWaiters(t, 2)
				waiters = 2
			} else {
				require.ErrorIs(t, (<-results).err, ErrPoolWaiterCapReached)
			}

			require.True(t, holder.Escape())
			holder.Recycle()
			for range waiters {
				requireServed(t, results).Recycle()
			}
			assert.Zero(t, p.WaitersQueued())
			assert.Zero(t, p.AdmissionTokensInUse())
			assert.Zero(t, p.AdmissionLongLaneInUse())
		})
	}
}

func TestAdmissionCloseReleasesHolds(t *testing.T) {
	p := newAdmissionTestPool(t, 3, 2, 1, nil)
	escaped := p.mustGet(t, nil)
	require.True(t, escaped.Escape())
	holder := p.mustGet(t, sFoo)
	other := p.mustGet(t, nil)

	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()
	require.Eventually(t, func() bool { return p.Capacity() == 0 }, 5*time.Second, time.Millisecond)
	escaped.Recycle()
	holder.Recycle()
	other.Recycle()
	<-closed

	assert.Zero(t, p.AdmissionTokensInUse())
	assert.Zero(t, p.AdmissionLongLaneInUse())
	assert.Zero(t, p.Active())
	_, err := p.Get(t.Context(), nil)
	assert.ErrorIs(t, err, ErrConnPoolClosed)
}

func TestAdmissionStrandedWaitTime(t *testing.T) {
	p := newAdmissionTestPool(t, 2, 1, 1, nil)
	p.wait.onEnqueued = nil
	holder := p.mustGet(t, nil)
	waiting := p.getAsync(t.Context(), nil)
	p.waitForWaiters(t, 1)

	p.admission.limit.Store(2)
	served := requireServed(t, waiting)
	assert.Positive(t, p.AdmissionStrandedWaitTime())
	p.admission.strandedNs.Store(0)
	served.Recycle()
	holder.Recycle()
}

func TestAdmissionOldConnectFailureDoesNotHideStranding(t *testing.T) {
	p := newAdmissionTestPool(t, 2, 1, 1, nil)
	p.wait.onEnqueued = nil
	holder := p.mustGet(t, nil)
	waiting := p.getAsync(t.Context(), nil)
	p.waitForWaiters(t, 1)

	p.admission.connectFailed.Store(true)
	time.Sleep(250 * time.Millisecond)
	p.admission.limit.Store(2)
	served := requireServed(t, waiting)
	assert.Positive(t, p.AdmissionStrandedWaitTime())
	p.admission.strandedNs.Store(0)
	served.Recycle()
	holder.Recycle()
}

func TestAdmissionConnectFailureIsNotStranded(t *testing.T) {
	p := newAdmissionTestPool(t, 2, 1, 1, nil)
	holder := p.mustGet(t, nil)
	waiting := p.getAsync(t.Context(), nil)
	p.waitForWaiters(t, 1)

	p.state.chaos.failConnect.Store(true)
	require.True(t, holder.Escape())
	time.Sleep(350 * time.Millisecond)
	assert.Zero(t, p.AdmissionStrandedWaitTime())
	requireWaiting(t, waiting)

	p.state.chaos.failConnect.Store(false)
	requireServed(t, waiting).Recycle()
	holder.Recycle()
}

func TestAdmissionStats(t *testing.T) {
	exporter := servenv.NewExporter("AdmissionStatsTest", "Pool")
	p := newAdmissionTestPool(t, 4, 3, 2, nil)
	p.RegisterStats(exporter, "AdmissionStatsPool")

	held := p.mustGet(t, nil)
	escaped := p.mustGet(t, nil)
	require.True(t, escaped.Escape())
	p.admission.stall.refusals[refusedBackstop].Store(4)
	p.admission.stall.refusals[refusedLongLaneFull].Store(2)
	p.admission.stall.fires.Store(7)
	p.admission.stall.meanNs.Store(math.Float64bits(float64(3 * time.Millisecond)))
	p.admission.stall.samples.Store(5)

	for name, want := range map[string]string{
		"AdmissionStatsPoolAdmissionTokenLimit":      `{"AdmissionStatsTest": 3}`,
		"AdmissionStatsPoolAdmissionTokensInUse":     `{"AdmissionStatsTest": 1}`,
		"AdmissionStatsPoolAdmissionLongLaneLimit":   `{"AdmissionStatsTest": 2}`,
		"AdmissionStatsPoolAdmissionLongLaneInUse":   `{"AdmissionStatsTest": 1}`,
		"AdmissionStatsPoolAdmissionEscapes":         `{"AdmissionStatsTest": 1}`,
		"AdmissionStatsPoolAdmissionStallTimerFires": `{"AdmissionStatsTest": 7}`,
		"AdmissionStatsPoolAdmissionCalmMean":        `{"AdmissionStatsTest": 3000000}`,
		"AdmissionStatsPoolAdmissionCalmSamples":     `{"AdmissionStatsTest": 5}`,
		"AdmissionStatsPoolAdmissionEscapeRefusals": `{
			"AdmissionStatsTest.long_lane_full": 2,
			"AdmissionStatsTest.backstop": 4,
			"AdmissionStatsTest.lock": 0,
			"AdmissionStatsTest.admission_off": 0,
			"AdmissionStatsTest.no_token": 0
		}`,
		"AdmissionStatsPoolAdmissionStrandedWaitTime": `{"AdmissionStatsTest": 0}`,
	} {
		v := expvar.Get(name)
		require.NotNil(t, v, name)
		assert.JSONEq(t, want, v.String(), name)
	}
	require.NotNil(t, expvar.Get("AdmissionStatsPoolAdmissionRunnableBaseline"), "the baseline is sampled from the host, so only its presence is checked")
	held.Recycle()
	escaped.Recycle()

	off := NewPool(&Config[*TestConn]{Capacity: 1})
	off.RegisterStats(exporter, "AdmissionStatsOffPool")
	assert.Nil(t, expvar.Get("AdmissionStatsOffPoolAdmissionTokenLimit"))
}

func BenchmarkAdmissionGetRecycle(b *testing.B) {
	for _, bc := range []struct {
		name      string
		admission AdmissionConfig
	}{
		{name: "off"},
		{name: "toggleable-off", admission: AdmissionConfig{Toggleable: true, Tokens: 64, LongLane: 64}},
		{name: "on", admission: AdmissionConfig{Enabled: true, Tokens: 64, LongLane: 64}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			var state TestState
			pool := NewPool(&Config[*TestConn]{
				Capacity:  64,
				Admission: bc.admission,
			}).Open(newConnector(&state), nil)
			defer pool.Close()
			ctx := context.Background()

			b.Run("serial", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					conn, err := pool.Get(ctx, nil)
					if err != nil {
						b.Fatal(err)
					}
					conn.Recycle()
				}
			})
			b.Run("parallel", func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						conn, err := pool.Get(ctx, nil)
						if err != nil {
							b.Error(err)
							return
						}
						conn.Recycle()
					}
				})
			})
		})
	}
}
