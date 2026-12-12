//go:build review943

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

package tabletserver

// Review tests for slackhq/vitess#943. Run with:
//
//	go test -tags=review943 -race -count=1 -run=Review943 -v ./go/vt/vttablet/tabletserver/
//	go test -tags=review943 -run=^$ -bench=Review943 -benchmem -count=6 ./go/vt/vttablet/tabletserver/

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

// review943RecycleWhileStateLockHeld queues one request behind a 1-connection read pool,
// takes the state manager mutex (as Broadcast does while it reads replication status),
// and reports whether returning the connection finishes within 500ms.
func review943RecycleWhileStateLockHeld(t *testing.T, mode string) (returned bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := tabletenv.NewDefaultConfig()
	cfg.OltpReadPool.Size = 1
	require.NoError(t, cfg.LoadshedOltpRead.SetMode(mode))
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer db.Close()
	defer tsv.StopService()

	conn, err := tsv.qe.conns.Get(ctx, nil)
	require.NoError(t, err)

	waiter := make(chan error, 1)
	go func() {
		queued, err := tsv.qe.conns.Get(ctx, nil)
		if queued != nil {
			queued.Recycle()
		}
		waiter <- err
	}()
	require.Eventually(t, func() bool { return tsv.qe.conns.WaitersQueued() == 1 }, 30*time.Second, time.Millisecond)

	tsv.sm.mu.Lock()
	recycled := make(chan struct{})
	go func() {
		conn.Recycle()
		close(recycled)
	}()
	select {
	case <-recycled:
		returned = true
	case <-time.After(500 * time.Millisecond):
	}
	tsv.sm.mu.Unlock()

	<-recycled
	require.NoError(t, <-waiter)
	return returned
}

// Control: in off and enabled, returning a connection does not depend on the state manager.
func TestReview943_Char_RecycleIndependentOfStateLock(t *testing.T) {
	for _, mode := range []string{"off", "enabled"} {
		t.Run(mode, func(t *testing.T) {
			assert.True(t, review943RecycleWhileStateLockHeld(t, mode))
		})
	}
}

// With enabled-replicas the Mode callback takes sm.mu on every waitlist operation, under
// the pool mutex. The test tablet is a PRIMARY, where enabled-replicas means off: the
// dependency is there even on tablets that never shed.
func TestReview943_Bug_EnabledReplicasRecycleBlocksOnStateLock(t *testing.T) {
	assert.True(t, review943RecycleWhileStateLockHeld(t, "enabled-replicas"),
		"conn.Recycle() did not finish while sm.mu was held: connections cannot reach queued requests while the state manager is busy")
}

// Cost of one Mode callback, as built by connpool.loadshedPoolConfig.
func BenchmarkReview943_ModeCallback(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, mode := range []string{"off", "enabled", "enabled-replicas"} {
		b.Run(mode, func(b *testing.B) {
			cfg := tabletenv.NewDefaultConfig()
			if err := cfg.LoadshedOltpRead.SetMode(mode); err != nil {
				b.Fatal(err)
			}
			db, tsv := setupTabletServerTestCustom(b, ctx, cfg, "", vtenv.NewTestEnv())
			defer db.Close()
			defer tsv.StopService()
			config := tsv.Config().LoadshedConfig("ConnPool")
			callback := func() loadshed.Mode {
				mode := config.ModeValue()
				if mode != tabletenv.LoadshedModeEnabledReplicas {
					return loadshed.Mode(mode)
				}
				return mode.EffectiveMode(tsv.TabletType())
			}

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_ = callback()
				}
			})
		})
	}
}

// The PR adds this call to every Execute, successful or not, in every mode.
func BenchmarkReview943_QueryTimingsByErrorCodeAdd(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, tsv := setupTabletServerTest(b, ctx, "")
	defer db.Close()
	defer tsv.StopService()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tsv.stats.QueryTimingsByErrorCode.Add("OK", time.Millisecond)
		}
	})
}
