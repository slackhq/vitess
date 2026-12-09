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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/pools/smartconnpool"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

type streamTestConn struct{ closed atomic.Bool }

func (c *streamTestConn) ApplySetting(context.Context, *smartconnpool.Setting) error { return nil }
func (c *streamTestConn) ResetSetting(context.Context) error                         { return nil }
func (c *streamTestConn) Setting() *smartconnpool.Setting                            { return nil }
func (c *streamTestConn) IsClosed() bool                                             { return c.closed.Load() }
func (c *streamTestConn) Close()                                                     { c.closed.Store(true) }

type streamTestPool = smartconnpool.ConnPool[*streamTestConn]

const streamTestPoolCapacity = 4

// newStreamTestPool builds a stream pool whose Snake config comes from the
// default tablet config, through the same adapter that NewPool uses.
func newStreamTestPool(t *testing.T, configure func(*tabletenv.LoadshedConfig)) (*streamTestPool, int) {
	cfg := tabletenv.NewDefaultConfig()
	require.NoError(t, cfg.LoadshedOlapRead.SetMode(string(tabletenv.LoadshedModeEnabled)))
	if configure != nil {
		configure(&cfg.LoadshedOlapRead)
	}
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	pool := smartconnpool.NewPool(&smartconnpool.Config[*streamTestConn]{
		Capacity:   streamTestPoolCapacity,
		PoolName:   "StreamConnPool",
		PoolConfig: loadshedPoolConfig{env: env},
	})
	pool.Open(func(context.Context) (*streamTestConn, error) { return &streamTestConn{}, nil }, nil)
	t.Cleanup(pool.Close)
	return pool, cfg.LoadshedOlapReadDefaultPriority
}

func getStreamConn(ctx context.Context, pool *streamTestPool, priority int) (*smartconnpool.Pooled[*streamTestConn], error) {
	return pool.GetWithPriority(ctx, nil, priority, "")
}

// holdAllStreamConns takes every connection, as long-running streams would.
func holdAllStreamConns(t *testing.T, pool *streamTestPool) []*smartconnpool.Pooled[*streamTestConn] {
	held := make([]*smartconnpool.Pooled[*streamTestConn], 0, streamTestPoolCapacity)
	for range streamTestPoolCapacity {
		conn, err := pool.Get(context.Background(), nil)
		require.NoError(t, err)
		held = append(held, conn)
	}
	return held
}

type streamWaiters struct {
	ctx             context.Context
	cancel          context.CancelFunc
	pool            *streamTestPool
	start           time.Time
	release         chan struct{}
	wg              sync.WaitGroup
	shed            atomic.Int64
	undroppableShed atomic.Int64
	firstShedNs     atomic.Int64
}

func newStreamWaiters(pool *streamTestPool) *streamWaiters {
	ctx, cancel := context.WithCancel(context.Background())
	return &streamWaiters{ctx: ctx, cancel: cancel, pool: pool, start: time.Now(), release: make(chan struct{})}
}

// spawn starts a stream that waits for a connection with no deadline, which is
// how the stream pool behaves with its default timeout of 0. A stream that gets
// a connection holds it until stop.
func (w *streamWaiters) spawn(priority int) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		conn, err := getStreamConn(w.ctx, w.pool, priority)
		switch {
		case errors.Is(err, smartconnpool.ErrPoolLoadShed):
			w.shed.Add(1)
			w.firstShedNs.CompareAndSwap(0, time.Since(w.start).Nanoseconds())
			if priority == loadshed.PriorityUndroppable {
				w.undroppableShed.Add(1)
			}
		case err == nil:
			<-w.release
			conn.Recycle()
		}
	}()
}

func (w *streamWaiters) stop(held []*smartconnpool.Pooled[*streamTestConn]) {
	close(w.release)
	w.cancel()
	for _, conn := range held {
		conn.Recycle()
	}
	w.wg.Wait()
}

func TestStreamPoolLoadshedLongHeldStreams(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-second real-time test")
	}

	// The pool is full of long-running streams and one of them finishes every
	// 500ms. Streams arrive every 50ms, 10 times what the pool can serve, and
	// every 20th one is undroppable. A stream that gets a connection keeps it
	// for the rest of the test. Returns the arrivals and the streams shed
	// during the window.
	runSaturated := func(t *testing.T, configure func(*tabletenv.LoadshedConfig)) (int64, int64) {
		pool, priority := newStreamTestPool(t, configure)
		held := holdAllStreamConns(t, pool)
		waiters := newStreamWaiters(pool)

		const (
			window       = 1500 * time.Millisecond
			arrivalEvery = 50 * time.Millisecond
			releaseEvery = 500 * time.Millisecond
		)
		var arrivals int64
		nextRelease := waiters.start.Add(releaseEvery)
		for time.Since(waiters.start) < window {
			if arrivals%20 == 19 {
				waiters.spawn(loadshed.PriorityUndroppable)
			} else {
				waiters.spawn(priority)
			}
			arrivals++
			if !time.Now().Before(nextRelease) && len(held) > 0 {
				held[0].Recycle()
				held = held[1:]
				nextRelease = nextRelease.Add(releaseEvery)
			}
			time.Sleep(arrivalEvery)
		}
		shed := waiters.shed.Load()
		waiters.stop(held)

		t.Logf("arrivals=%d shed=%d", arrivals, shed)
		assert.Zero(t, waiters.undroppableShed.Load())
		return arrivals, shed
	}

	t.Run("defaults shed little while saturated", func(t *testing.T) {
		t.Parallel()
		arrivals, shed := runSaturated(t, nil)
		assert.LessOrEqual(t, shed, arrivals/10)
	})

	// Control: the 5ms target and ratio of 20 that the stream pool used to
	// share with the OLTP-read pool shed most arrivals in the same window.
	t.Run("oltp target and ratio shed most while saturated", func(t *testing.T) {
		t.Parallel()
		oltp := tabletenv.NewDefaultConfig().LoadshedOltpRead
		arrivals, shed := runSaturated(t, func(cfg *tabletenv.LoadshedConfig) {
			require.NoError(t, cfg.SetTarget(oltp.TargetValue()))
			require.NoError(t, cfg.SetIntervalRatio(oltp.IntervalRatioValue()))
		})
		assert.GreaterOrEqual(t, shed, arrivals/2)
	})

	// No stream finishes, so no wait ever drops below target. The defaults
	// wait one interval before the first drop, then shed most of the
	// droppable backlog. Snake keeps a small floor of droppable waiters.
	t.Run("defaults shed a persistent backlog", func(t *testing.T) {
		t.Parallel()
		pool, priority := newStreamTestPool(t, nil)
		held := holdAllStreamConns(t, pool)
		waiters := newStreamWaiters(pool)

		const (
			droppable   = 24
			undroppable = 2
		)
		for range droppable {
			waiters.spawn(priority)
		}
		for range undroppable {
			waiters.spawn(loadshed.PriorityUndroppable)
		}
		require.Eventually(t, func() bool {
			return waiters.shed.Load() >= droppable*3/4
		}, 10*time.Second, 10*time.Millisecond)
		firstShed := time.Duration(waiters.firstShedNs.Load())
		elapsed := time.Since(waiters.start)
		waiters.stop(held)

		t.Logf("shed=%d first shed after %v, %d shed after %v", waiters.shed.Load(), firstShed, droppable*3/4, elapsed)
		assert.GreaterOrEqual(t, firstShed, 900*time.Millisecond)
		assert.Zero(t, waiters.undroppableShed.Load())
	})
}

// With Snake enabled, the stream pool's waiter cap is a hard ceiling that
// also bounds undroppable streams. An undroppable arrival at the cap
// displaces a queued droppable stream; once only undroppable streams are
// queued, further arrivals are rejected.
func TestStreamPoolWaiterCapBoundsUndroppableStreams(t *testing.T) {
	pool, defaultPriority := newStreamTestPool(t, nil)
	require.NotEqual(t, loadshed.PriorityUndroppable, defaultPriority)
	const maxWaiters = 3
	pool.SetMaxWaiters(maxWaiters)
	held := holdAllStreamConns(t, pool)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		for _, conn := range held {
			conn.Recycle()
		}
		wg.Wait()
	})
	waitFor := func(priority int) chan error {
		errs := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := getStreamConn(ctx, pool, priority)
			if conn != nil {
				conn.Recycle()
			}
			errs <- err
		}()
		return errs
	}
	receive := func(errs chan error) error {
		select {
		case err := <-errs:
			return err
		case <-time.After(10 * time.Second):
			require.Fail(t, "timed out waiting for a stream to return")
			return nil
		}
	}
	queued := func(n int64) {
		require.Eventually(t, func() bool {
			return pool.WaitersQueued() == n
		}, 10*time.Second, time.Millisecond)
	}

	undroppable := []chan error{waitFor(loadshed.PriorityUndroppable), waitFor(loadshed.PriorityUndroppable)}
	queued(2)
	droppable := waitFor(defaultPriority)
	queued(maxWaiters)

	// A droppable arrival ties the queued droppable stream: rejected.
	assert.ErrorIs(t, receive(waitFor(defaultPriority)), smartconnpool.ErrPoolWaiterCapReached)

	// An undroppable arrival displaces the droppable stream.
	undroppable = append(undroppable, waitFor(loadshed.PriorityUndroppable))
	assert.ErrorIs(t, receive(droppable), smartconnpool.ErrPoolLoadShed)
	queued(maxWaiters)

	// Only undroppable streams are queued now; the cap still holds.
	assert.ErrorIs(t, receive(waitFor(loadshed.PriorityUndroppable)), smartconnpool.ErrPoolWaiterCapReached)
	assert.EqualValues(t, 3, pool.Metrics.WaiterCapRejected())

	cancel()
	for _, errs := range undroppable {
		err := receive(errs)
		assert.Error(t, err)
		assert.NotErrorIs(t, err, smartconnpool.ErrPoolLoadShed, "undroppable streams are never shed")
	}
}
