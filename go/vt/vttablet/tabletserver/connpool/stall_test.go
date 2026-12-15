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

package connpool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/pools/smartconnpool"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/dbconfigs"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

// newStallTestPool opens a pool named poolName with admission and the stall
// timer on, and a 1ms calm mean seed, so an armed query escapes after 2ms.
func newStallTestPool(t *testing.T, db *fakesqldb.DB, poolName string, capacity, tokens int, modify func(*tabletenv.AdmissionConfig)) *Pool {
	t.Helper()
	cfg := tabletenv.NewDefaultConfig()
	admission := &cfg.LoadshedOltpReadAdmission
	admission.Mode = tabletenv.AdmissionModeEnabled
	admission.FixedTokens = tokens
	admission.StallTimer = true
	admission.MeanSeed = time.Millisecond
	admission.EscapeBackstop = 0
	if modify != nil {
		modify(admission)
	}
	pool := NewPool(tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name()), poolName, tabletenv.ConnPoolConfig{
		Size:        capacity,
		IdleTimeout: 10 * time.Second,
	})
	params := dbconfigs.New(db.ConnParams())
	pool.Open(params, params, params)
	return pool
}

func TestStallTimerEscapesSlowExec(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	pool := newStallTestPool(t, db, "ConnPool", 2, 1, nil)
	defer pool.Close()

	db.AddQuery("slow", &sqltypes.Result{})
	release := make(chan struct{})
	db.SetBeforeFunc("slow", func() { <-release })

	ctx := t.Context()
	slow, err := pool.Get(ctx, nil)
	require.NoError(t, err)
	assert.Same(t, slow, slow.Conn.pooled)
	assert.EqualValues(t, 1, pool.AdmissionTokensInUse())

	done := make(chan error, 1)
	go func() {
		_, err := slow.Conn.Exec(ctx, "slow", 1, false)
		done <- err
	}()

	assert.Eventually(t, func() bool { return pool.AdmissionEscapes() == 1 }, 5*time.Second, time.Millisecond)
	assert.EqualValues(t, 1, pool.AdmissionStallTimerFires())
	assert.EqualValues(t, 1, pool.AdmissionLongLaneInUse())
	assert.Zero(t, pool.AdmissionTokensInUse())

	// The escaped query gave its token back, so another borrower gets one.
	getCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	next, err := pool.Get(getCtx, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, pool.AdmissionTokensInUse())
	next.Recycle()

	close(release)
	require.NoError(t, <-done)
	assert.Zero(t, pool.AdmissionCalmSamples(), "an escaped query isn't sampled")
	slow.Recycle()
	assert.Zero(t, pool.AdmissionLongLaneInUse())
	assert.Zero(t, pool.AdmissionTokensInUse())
}

func TestStallTimerSamplesCalmExec(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	// A tiny decay makes each calm sample replace the mean. The calm mean is
	// kept with the stall timer off too.
	pool := newStallTestPool(t, db, "ConnPool", 4, 4, func(c *tabletenv.AdmissionConfig) {
		c.MeanDecay = time.Nanosecond
		c.StallTimer = false
	})
	defer pool.Close()
	db.AddQuery("fast", &sqltypes.Result{})

	conn, err := pool.Get(t.Context(), nil)
	require.NoError(t, err)
	defer conn.Recycle()
	for range 3 {
		_, err := conn.Conn.Exec(t.Context(), "fast", 1, false)
		require.NoError(t, err)
	}
	assert.EqualValues(t, 3, pool.AdmissionCalmSamples())
	assert.Positive(t, pool.AdmissionCalmMean())
	assert.NotEqual(t, time.Millisecond, pool.AdmissionCalmMean())
	mean := pool.AdmissionCalmMean()

	// Streams aren't sampled.
	err = conn.Conn.Stream(t.Context(), "fast", func(*sqltypes.Result) error { return nil },
		func() *sqltypes.Result { return &sqltypes.Result{} }, 1024, querypb.ExecuteOptions_ALL)
	require.NoError(t, err)
	assert.EqualValues(t, 3, pool.AdmissionCalmSamples())
	assert.Equal(t, mean, pool.AdmissionCalmMean())
	assert.Zero(t, pool.AdmissionEscapes())
}

func TestStallTimerSkipsSettings(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	pool := newStallTestPool(t, db, "ConnPool", 2, 1, nil)
	defer pool.Close()

	db.AddQuery("set slow", &sqltypes.Result{})
	release := make(chan struct{})
	db.SetBeforeFunc("set slow", func() { <-release })

	conn, err := pool.Get(t.Context(), nil)
	require.NoError(t, err)
	defer conn.Recycle()
	done := make(chan error, 1)
	go func() {
		done <- conn.Conn.ApplySetting(t.Context(), smartconnpool.NewSetting("set slow", ""))
	}()
	assert.Never(t, func() bool { return pool.AdmissionStallTimerFires() > 0 }, 50*time.Millisecond, time.Millisecond)
	close(release)
	require.NoError(t, <-done)
	assert.Zero(t, pool.AdmissionEscapes())
	assert.Zero(t, pool.AdmissionCalmSamples())
	assert.EqualValues(t, 1, pool.AdmissionTokensInUse())
}

func TestStallTimerKilledWhileArmed(t *testing.T) {
	for _, tt := range []struct {
		name string
		// mean is the calm mean seed; the stall timer fires after twice it.
		mean    time.Duration
		escaped bool
	}{
		{name: "before the timer fires", mean: 100 * time.Millisecond},
		{name: "after the timer escaped it", mean: time.Millisecond, escaped: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := fakesqldb.New(t)
			defer db.Close()
			pool := newStallTestPool(t, db, "ConnPool", 2, 1, func(c *tabletenv.AdmissionConfig) {
				c.MeanSeed = tt.mean
			})
			defer pool.Close()

			db.AddQuery("slow", &sqltypes.Result{})
			db.AddQueryPattern(`kill query \d+`, &sqltypes.Result{})
			started := make(chan struct{})
			release := make(chan struct{})
			db.SetBeforeFunc("slow", func() {
				close(started)
				<-release
			})

			conn, err := pool.Get(t.Context(), nil)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := conn.Conn.Exec(ctx, "slow", 1, false)
				done <- err
			}()
			<-started
			if tt.escaped {
				require.Eventually(t, func() bool { return pool.AdmissionEscapes() == 1 }, 5*time.Second, time.Millisecond)
				assert.EqualValues(t, 1, pool.AdmissionLongLaneInUse())
			} else {
				assert.Zero(t, pool.AdmissionStallTimerFires())
				assert.EqualValues(t, 1, pool.AdmissionTokensInUse())
			}
			// Once cancel returns, the query's kill has started, and the query
			// returns its error whenever it finishes.
			cancel()
			close(release)
			require.ErrorContains(t, <-done, "Query execution was interrupted")

			fires, escapes := pool.AdmissionStallTimerFires(), pool.AdmissionEscapes()
			conn.Recycle()
			assert.Never(t, func() bool {
				return pool.AdmissionStallTimerFires() != fires || pool.AdmissionEscapes() != escapes
			}, 4*tt.mean+50*time.Millisecond, time.Millisecond, "the timer was stopped before the connection was recycled")
			if tt.escaped {
				assert.EqualValues(t, 1, escapes)
			} else {
				assert.Zero(t, fires)
				assert.Zero(t, escapes)
			}
			assert.Zero(t, pool.AdmissionCalmSamples(), "a killed query isn't sampled")
			assert.Zero(t, pool.AdmissionTokensInUse())
			assert.Zero(t, pool.AdmissionLongLaneInUse())
			assert.Zero(t, pool.InUse())
		})
	}
}

func TestStallTimerStoppedWhenStreamPanics(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	pool := newStallTestPool(t, db, "ConnPool", 2, 1, func(c *tabletenv.AdmissionConfig) {
		c.MeanSeed = 20 * time.Millisecond
	})
	defer pool.Close()
	db.AddQuery("stream", sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "int64"), "1"))

	conn, err := pool.Get(t.Context(), nil)
	require.NoError(t, err)
	assert.PanicsWithValue(t, "callback", func() {
		_ = conn.Conn.Stream(context.Background(), "stream", func(*sqltypes.Result) error { panic("callback") },
			func() *sqltypes.Result { return &sqltypes.Result{} }, 1024, querypb.ExecuteOptions_ALL)
	})
	assert.EqualValues(t, 1, pool.AdmissionTokensInUse())
	assert.Never(t, func() bool { return pool.AdmissionStallTimerFires() > 0 }, 100*time.Millisecond, time.Millisecond,
		"the timer was stopped when the stream panicked")
	conn.Close()
	conn.Recycle()
	assert.Zero(t, pool.AdmissionTokensInUse())
	assert.Zero(t, pool.AdmissionLongLaneInUse())
}

func TestStallTimerOnlyOnOltpReadPool(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	pool := newStallTestPool(t, db, "StreamConnPool", 2, 1, nil)
	defer pool.Close()

	conn, err := pool.Get(t.Context(), nil)
	require.NoError(t, err)
	defer conn.Recycle()
	assert.Same(t, conn, conn.Conn.pooled)
	assert.False(t, conn.StartStallTimer())
}
