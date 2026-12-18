/*
Copyright 2023 The Vitess Authors.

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
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

type StressConn struct {
	setting *Setting
	owner   atomic.Int32
	closed  atomic.Bool
}

func (b *StressConn) Expired(_ time.Duration) bool {
	return false
}

func (b *StressConn) IsSettingApplied() bool {
	return b.setting != nil
}

func (b *StressConn) IsSameSetting(setting string) bool {
	return b.setting != nil && b.setting.ApplyQuery() == setting
}

var _ Connection = (*StressConn)(nil)

func (b *StressConn) ApplySetting(ctx context.Context, setting *Setting) error {
	b.setting = setting
	return nil
}

func (b *StressConn) ResetSetting(ctx context.Context) error {
	b.setting = nil
	return nil
}

func (b *StressConn) Setting() *Setting {
	return b.setting
}

func (b *StressConn) IsClosed() bool {
	return b.closed.Load()
}

func (b *StressConn) Close() {
	b.closed.Store(true)
}

func TestStackRace(t *testing.T) {
	const Count = 64
	const Procs = 32

	var wg sync.WaitGroup
	var stack connStack[*StressConn]
	var done atomic.Bool

	for c := 0; c < Count; c++ {
		stack.Push(&Pooled[*StressConn]{Conn: &StressConn{}})
	}

	for i := 0; i < Procs; i++ {
		wg.Add(1)
		go func(tid int32) {
			defer wg.Done()
			for !done.Load() {
				if conn, ok := stack.Pop(); ok {
					previousOwner := conn.Conn.owner.Swap(tid)
					if previousOwner != 0 {
						panic(fmt.Errorf("owner race: %d with %d", tid, previousOwner))
					}
					runtime.Gosched()
					previousOwner = conn.Conn.owner.Swap(0)
					if previousOwner != tid {
						panic(fmt.Errorf("owner race: %d with %d", previousOwner, tid))
					}
					stack.Push(conn)
				}
			}
		}(int32(i + 1))
	}

	time.Sleep(5 * time.Second)
	done.Store(true)
	wg.Wait()

	for c := 0; c < Count; c++ {
		conn, ok := stack.Pop()
		require.NotNil(t, conn)
		require.True(t, ok)
	}
}

func TestStress(t *testing.T) {
	const parallelism = 8

	connect := func(ctx context.Context) (*StressConn, error) {
		return &StressConn{}, nil
	}

	tests := []struct {
		name         string
		capacity     int64
		opsPerWorker int64
		duration     time.Duration
		poolConfig   PoolConfig
		toggle       bool
	}{
		{name: "legacy", capacity: 2, opsPerWorker: 1000},
		{name: "snake", capacity: 2, opsPerWorker: 1000, poolConfig: newMutableTestPoolConfig(loadshed.ModeShadow)},
		{name: "stack", capacity: 64, duration: 5 * time.Second},
		{name: "toggling", capacity: 2, duration: 5 * time.Second, poolConfig: newMutableTestPoolConfig(loadshed.ModeOff), toggle: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := NewPool[*StressConn](&Config[*StressConn]{
				Capacity:   tt.capacity,
				PoolName:   "ConnPool",
				PoolConfig: tt.poolConfig,
			}).Open(connect, nil)
			t.Cleanup(pool.Close)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			wg, ctx := errgroup.WithContext(ctx)
			t.Cleanup(func() {
				cancel()
				_ = wg.Wait()
			})
			stopAt := time.Now().Add(tt.duration)
			completed := make([]atomic.Int64, parallelism)
			migrations := make(map[loadshed.Mode]int)
			if tt.toggle {
				config := tt.poolConfig.(*mutableTestPoolConfig)
				wg.Go(func() error {
					modes := []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled}
					ticker := time.NewTicker(time.Millisecond)
					defer ticker.Stop()
					modeIndex := 0
					observed := false
					var before int64
					for {
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-ticker.C:
							if !time.Now().Before(stopAt) {
								return nil
							}
							var progress int64
							for worker := range completed {
								progress += completed[worker].Load()
							}
							mode := modes[modeIndex%len(modes)]
							wl := &pool.wait
							wl.mu.Lock()
							queued := wl.list.Len() > 0 && wl.snake.Len() == 0
							if mode != loadshed.ModeOff {
								queued = wl.snake.Len() > 0 && wl.list.Len() == 0
							}
							if wl.activeMode == mode && queued {
								if !observed {
									before = progress
									observed = true
								} else if progress > before {
									if modeIndex > 0 {
										migrations[mode]++
									}
									modeIndex++
									config.setMode(modes[modeIndex%len(modes)])
									observed = false
								}
							}
							wl.mu.Unlock()
						}
					}
				})
			}
			for p := range parallelism {
				tid := int32(p + 1)
				priority := 0
				if tt.toggle {
					priority = p
				}
				wg.Go(func() error {
					for completed[p].Load() < tt.opsPerWorker || time.Now().Before(stopAt) {
						if err := ctx.Err(); err != nil {
							return err
						}
						conn, err := pool.get(ctx, priority)
						if err != nil {
							if tt.toggle && errors.Is(err, ErrPoolLoadShed) {
								continue
							}
							return err
						}

						previousOwner := conn.Conn.owner.Swap(tid)
						if previousOwner != 0 {
							conn.Recycle()
							return fmt.Errorf("owner race: %d with %d", tid, previousOwner)
						}
						runtime.Gosched()
						previousOwner = conn.Conn.owner.Swap(0)
						if previousOwner != tid {
							conn.Recycle()
							return fmt.Errorf("owner race: %d with %d", previousOwner, tid)
						}
						conn.Recycle()
						completed[p].Add(1)
					}
					return nil
				})
			}

			require.NoError(t, wg.Wait())
			for i := range completed {
				if tt.duration == 0 {
					assert.Equal(t, tt.opsPerWorker, completed[i].Load(), "worker %d", i)
				} else {
					assert.Positive(t, completed[i].Load(), "worker %d", i)
				}
			}
			if tt.toggle {
				for _, mode := range []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled} {
					assert.Positive(t, migrations[mode], "queued migration and progress in mode %s", mode)
				}
			}
		})
	}
}

func TestAdmissionStress(t *testing.T) {
	const (
		parallelism = 16
		capacity    = 6
		tokens      = 3
		longLane    = 2
		duration    = 2 * time.Second
	)

	connect := func(ctx context.Context) (*StressConn, error) {
		return &StressConn{}, nil
	}
	settings := []*Setting{nil, NewSetting("set a=1", "set a=0"), NewSetting("set b=1", "set b=0")}
	modes := []loadshed.Mode{loadshed.ModeOff, loadshed.ModeShadow, loadshed.ModeEnabled}

	tests := []struct {
		name       string
		poolConfig PoolConfig
		toggle     bool
		close      bool
		// toggleAdmission turns admission on and off between and during rounds.
		toggleAdmission bool
		// stall arms stall timers that fire during some borrows.
		stall bool
	}{
		{name: "snake off"},
		{name: "snake shadow", poolConfig: newMutableTestPoolConfig(loadshed.ModeShadow)},
		{name: "snake enabled", poolConfig: newMutableTestPoolConfig(loadshed.ModeEnabled)},
		{name: "snake toggling", poolConfig: newMutableTestPoolConfig(loadshed.ModeOff), toggle: true},
		{name: "admission toggling", poolConfig: newMutableTestPoolConfig(loadshed.ModeEnabled), toggleAdmission: true},
		{name: "pool close", close: true},
		{name: "stall timer", poolConfig: newMutableTestPoolConfig(loadshed.ModeEnabled), toggleAdmission: true, stall: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := NewPool[*StressConn](&Config[*StressConn]{
				Capacity:   capacity,
				PoolName:   "ConnPool",
				PoolConfig: tt.poolConfig,
				Admission: AdmissionConfig{
					Enabled:       true,
					Toggleable:    tt.toggleAdmission,
					Tokens:        tokens,
					LongLane:      longLane,
					StallTimer:    tt.stall,
					StallMultiple: 2,
					MeanDecay:     time.Minute,
					MeanSeed:      10 * time.Microsecond,
				},
			}).Open(connect, nil)
			t.Cleanup(pool.Close)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			stopAt := time.Now().Add(duration)
			var completed, escapes, stalls atomic.Int64
			closed := false

			// Each round ends with no outside calls into the pool, so a waiter whose
			// wakeup was lost stays queued until the stranded check finds it.
			for round := 0; (tt.close || time.Now().Before(stopAt)) && !closed; round++ {
				pool.SetAdmissionTokenLimit(int64(1 + round%(capacity+1)))
				pool.SetAdmissionLongLane(int64(round % (longLane + 1)))
				if tt.toggle {
					tt.poolConfig.(*mutableTestPoolConfig).setMode(modes[round%len(modes)])
				}
				if tt.toggleAdmission {
					require.NoError(t, pool.SetAdmissionEnabled(round%2 == 0))
				}
				if tt.stall {
					pool.SetAdmissionStallTimer(round%5 != 0)
				}

				var wg errgroup.Group
				if tt.toggleAdmission && round%3 == 1 {
					wg.Go(func() error {
						runtime.Gosched()
						return pool.SetAdmissionEnabled(round%2 != 0)
					})
				}
				if round%4 == 1 {
					wg.Go(func() error {
						runtime.Gosched()
						pool.SetAdmissionTokenLimit(1)
						return nil
					})
				}
				if tt.close && time.Until(stopAt) < duration/2 {
					closed = true
					wg.Go(func() error {
						pool.Close()
						return nil
					})
				}
				for w := range parallelism {
					tid := int32(w + 1)
					patient := w%2 == 0
					wg.Go(func() error {
						for i := range 3 {
							getCtx, getCancel := ctx, context.CancelFunc(func() {})
							if !patient {
								getCtx, getCancel = context.WithTimeout(ctx, time.Duration((i+round)%3)*time.Millisecond)
							}
							conn, err := pool.Get(getCtx, settings[i%len(settings)])
							getCancel()
							if err != nil {
								switch {
								case errors.Is(err, ErrPoolLoadShed):
								case !patient && (errors.Is(err, ErrTimeout) || errors.Is(err, ErrCtxTimeout)):
								case closed && (errors.Is(err, ErrConnPoolClosed) || errors.Is(err, ErrTimeout)):
									return nil
								default:
									return fmt.Errorf("worker %d: %w", tid, err)
								}
								continue
							}

							if previousOwner := conn.Conn.owner.Swap(tid); previousOwner != 0 {
								conn.Recycle()
								return fmt.Errorf("owner race: %d with %d", tid, previousOwner)
							}
							hold := conn.hold.Load()
							armed := tt.stall && (i+w+round)%3 == 1 && conn.StartStallTimer()
							escaped := (i+w+round)%3 == 0 && conn.Escape()
							if escaped {
								escapes.Add(1)
							}
							if i == 1 {
								time.Sleep(50 * time.Microsecond)
							}
							runtime.Gosched()
							if armed {
								conn.StopStallTimer()
								conn.RecordQuerySince(time.Now().Add(-10 * time.Microsecond))
								hold = conn.hold.Load()
								if hold == holdEscaped {
									escapes.Add(1)
									stalls.Add(1)
								}
								runtime.Gosched()
							}
							if !escaped && conn.hold.Load() != hold {
								conn.Recycle()
								return fmt.Errorf("worker %d: hold changed from %d to %d outside the borrower", tid, hold, conn.hold.Load())
							}
							if previousOwner := conn.Conn.owner.Swap(0); previousOwner != tid {
								conn.Recycle()
								return fmt.Errorf("owner race: %d with %d", previousOwner, tid)
							}
							// Tainting right after StopStallTimer races a timer that
							// fired but hasn't run its callback yet.
							if armed && (w+round)%2 == 0 {
								conn.Taint()
							} else {
								conn.Recycle()
							}
							completed.Add(1)
						}
						return nil
					})
				}
				require.NoError(t, wg.Wait())
			}

			assert.Equal(t, tt.close, closed)
			assert.Positive(t, completed.Load())
			assert.Positive(t, escapes.Load())
			assert.Equal(t, escapes.Load(), pool.AdmissionEscapes())
			if tt.stall {
				assert.Positive(t, stalls.Load())
			}
			assert.Zero(t, pool.AdmissionStrandedWaitTime(), "waiters were stranded with a token and a connection free")
			assert.Zero(t, pool.WaitersQueued())
			assert.Zero(t, pool.InUse())
			assert.Zero(t, pool.AdmissionTokensInUse())
			assert.Zero(t, pool.AdmissionLongLaneInUse())
			if tt.close {
				assert.Zero(t, pool.Active())
			}
		})
	}
}
