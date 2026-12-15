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
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newStallTestPool opens a pool whose stall timer fires after twice mean.
func newStallTestPool(t *testing.T, capacity, tokens, longLane int64, mean time.Duration, runnable func() (int64, bool)) admissionTestPool {
	t.Helper()
	return openAdmissionTestPool(t, capacity, nil, AdmissionConfig{
		Enabled:       true,
		Tokens:        tokens,
		LongLane:      longLane,
		StallTimer:    true,
		StallMultiple: 2,
		MeanDecay:     time.Minute,
		MeanSeed:      mean,
		Runnable:      runnable,
	})
}

func requireRefusals(t *testing.T, p admissionTestPool, want map[string]int64) {
	t.Helper()
	refusals := map[string]int64{"long_lane_full": 0, "backstop": 0, "lock": 0, "admission_off": 0, "no_token": 0}
	for reason, n := range want {
		refusals[reason] = n
	}
	require.Equal(t, refusals, p.AdmissionEscapeRefusals())
}

func TestAdmissionStallTimer(t *testing.T) {
	t.Run("escapes a stalled query", func(t *testing.T) {
		p := newStallTestPool(t, 2, 1, 1, 10*time.Millisecond, nil)
		assert.True(t, p.AdmissionStallTimer())
		assert.Equal(t, 2.0, p.AdmissionStallMultiple())
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)

		require.True(t, holder.StartStallTimer())
		served := requireServed(t, waiting)
		holder.StopStallTimer()
		assert.Equal(t, holdEscaped, holder.hold.Load())
		assert.EqualValues(t, 1, p.AdmissionEscapes())
		assert.EqualValues(t, 1, p.AdmissionLongLaneInUse())
		assert.EqualValues(t, 1, p.AdmissionStallTimerFires())
		requireRefusals(t, p, nil)
		served.Recycle()
		holder.Recycle()
	})

	t.Run("deadline is the stall multiple times the calm mean", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, 4*time.Millisecond, nil)
		assert.Equal(t, 8*time.Millisecond, p.admission.stall.deadline())
		p.SetAdmissionStallMultiple(3.5)
		assert.Equal(t, 14*time.Millisecond, p.admission.stall.deadline())
		p.SetAdmissionStallMultiple(0)
		p.SetAdmissionStallMultiple(-1)
		p.SetAdmissionStallMultiple(math.NaN())
		assert.Equal(t, 3.5, p.AdmissionStallMultiple(), "a multiple that isn't > 0 is ignored")
	})

	t.Run("does not escape a query that returns in time", func(t *testing.T) {
		p := newStallTestPool(t, 2, 1, 1, 25*time.Millisecond, nil)
		conn := p.mustGet(t, nil)
		for range 100 {
			require.True(t, conn.StartStallTimer())
			conn.StopStallTimer()
		}
		assert.Never(t, func() bool {
			return p.AdmissionStallTimerFires() > 0
		}, 100*time.Millisecond, 5*time.Millisecond)
		assert.Equal(t, holdToken, conn.hold.Load())
		assert.Zero(t, p.AdmissionEscapes())
		conn.Recycle()
	})

	t.Run("a stale callback does not escape", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer())
		s, stale := conn.stall, conn.stall.gen
		conn.StopStallTimer()
		conn.stalled(p.ConnPool, s, stale)
		assert.Equal(t, holdToken, conn.hold.Load(), "the callback lost the race with StopStallTimer")
		conn.Recycle()

		again := p.mustGet(t, nil)
		require.Same(t, conn, again)
		require.True(t, again.StartStallTimer())
		again.stalled(p.ConnPool, s, stale)
		assert.Equal(t, holdToken, again.hold.Load(), "a callback from an earlier borrow does not escape the new one")
		assert.Zero(t, p.AdmissionStallTimerFires())
		again.stalled(p.ConnPool, s, s.gen)
		assert.Equal(t, holdEscaped, again.hold.Load())
		again.StopStallTimer()
		assert.EqualValues(t, 1, p.AdmissionEscapes())
		assert.EqualValues(t, 1, p.AdmissionStallTimerFires())
		again.Recycle()
	})

	t.Run("a callback that runs after Taint does not touch the connection", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer())
		s, gen := conn.stall, conn.stall.gen
		conn.StopStallTimer()
		conn.Taint()
		require.Nil(t, conn.pool)
		// The callback fired before StopStallTimer and only got to run now.
		assert.NotPanics(t, func() { conn.stalled(p.ConnPool, s, gen) })
		assert.Zero(t, p.AdmissionStallTimerFires())
		assert.Zero(t, p.AdmissionEscapes())
		assert.Zero(t, p.AdmissionTokensInUse())
		assert.Zero(t, p.AdmissionLongLaneInUse())
	})

	t.Run("timers firing while the borrower stops and taints", func(t *testing.T) {
		p := newStallTestPool(t, 2, 1, 1, time.Microsecond, nil)
		var escaped int64
		for i := range 500 {
			conn := p.mustGet(t, nil)
			require.True(t, conn.StartStallTimer())
			if i%2 == 0 {
				runtime.Gosched()
			}
			conn.StopStallTimer()
			if conn.hold.Load() == holdEscaped {
				escaped++
			}
			conn.Taint()
		}
		assert.Equal(t, escaped, p.AdmissionEscapes())
		assert.Zero(t, p.AdmissionTokensInUse())
		assert.Zero(t, p.AdmissionLongLaneInUse())
	})

	t.Run("an overflowing deadline is clamped", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		p.SetAdmissionStallMultiple(math.MaxFloat64)
		assert.Equal(t, math.MaxFloat64, p.AdmissionStallMultiple())
		assert.Equal(t, maxStallDeadline, p.admission.stall.deadline())
		p.SetAdmissionStallMultiple(float64(math.MaxInt64) / float64(time.Hour) * 2)
		assert.Equal(t, maxStallDeadline, p.admission.stall.deadline())

		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer(), "a clamped deadline still arms")
		conn.StopStallTimer()
		assert.Zero(t, p.AdmissionStallTimerFires())
		conn.Recycle()

		p.SetAdmissionStallMultiple(2)
		p.admission.stall.meanNs.Store(math.Float64bits(0))
		assert.Zero(t, p.admission.stall.deadline())
	})

	t.Run("ignores an infinite multiple or backstop", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		p.SetAdmissionEscapeBackstop(3)
		p.SetAdmissionStallMultiple(math.Inf(1))
		p.SetAdmissionStallMultiple(math.Inf(-1))
		assert.Equal(t, 2.0, p.AdmissionStallMultiple())
		p.SetAdmissionEscapeBackstop(math.Inf(1))
		p.SetAdmissionEscapeBackstop(math.NaN())
		assert.Equal(t, 3.0, p.AdmissionEscapeBackstop())
	})

	t.Run("re-arms after the long lane refuses", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 0, time.Millisecond, nil)
		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer())
		require.Eventually(t, func() bool {
			return p.AdmissionEscapeRefusals()["long_lane_full"] >= 2
		}, 5*time.Second, time.Millisecond)
		assert.Equal(t, holdToken, conn.hold.Load(), "the token stays held")
		assert.Zero(t, p.AdmissionEscapes())

		p.SetAdmissionLongLane(1)
		require.Eventually(t, func() bool {
			return conn.hold.Load() == holdEscaped
		}, 5*time.Second, time.Millisecond)
		conn.StopStallTimer()
		refused := p.AdmissionEscapeRefusals()["long_lane_full"]
		assert.Equal(t, refused+1, p.AdmissionStallTimerFires())
		assert.EqualValues(t, 1, p.AdmissionEscapes())
		conn.Recycle()
	})

	t.Run("re-arms after the backstop refuses", func(t *testing.T) {
		cpus := int64(runtime.GOMAXPROCS(0))
		var runnable atomic.Int64
		runnable.Store(4 * cpus)
		p := newStallTestPool(t, 2, 1, 1, time.Millisecond, func() (int64, bool) {
			return runnable.Load(), true
		})
		p.SetAdmissionEscapeBackstop(4)
		holder := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)

		require.True(t, holder.StartStallTimer())
		require.Eventually(t, func() bool {
			return p.AdmissionEscapeRefusals()["backstop"] >= 1
		}, 5*time.Second, time.Millisecond)
		assert.Equal(t, holdToken, holder.hold.Load())
		requireWaiting(t, waiting)

		runnable.Store(4*cpus - 1)
		served := requireServed(t, waiting)
		holder.StopStallTimer()
		assert.Equal(t, holdEscaped, holder.hold.Load())
		refusals := p.AdmissionEscapeRefusals()
		assert.Equal(t, refusals["backstop"]+1, p.AdmissionStallTimerFires())
		requireRefusals(t, p, map[string]int64{"backstop": refusals["backstop"]})
		served.Recycle()
		holder.Recycle()
	})

	t.Run("backstop", func(t *testing.T) {
		cpus := int64(runtime.GOMAXPROCS(0))
		var runnable atomic.Int64
		readable := atomic.Bool{}
		readable.Store(true)
		p := newStallTestPool(t, 3, 3, 3, time.Hour, func() (int64, bool) {
			return runnable.Load(), readable.Load()
		})
		assert.Zero(t, p.AdmissionEscapeBackstop())
		runnable.Store(100 * cpus)

		first := p.mustGet(t, nil)
		require.True(t, first.Escape(), "a backstop of 0 is off")
		p.SetAdmissionEscapeBackstop(2.5)
		p.SetAdmissionEscapeBackstop(-1)
		assert.Equal(t, 2.5, p.AdmissionEscapeBackstop(), "a negative backstop is ignored")

		second := p.mustGet(t, nil)
		assert.Equal(t, refusedBackstop, second.escape(p.ConnPool))
		assert.False(t, second.Escape())
		readable.Store(false)
		require.True(t, second.Escape(), "an unreadable runnable count is not over the backstop")

		readable.Store(true)
		runnable.Store(int64(math.Ceil(2.5*float64(cpus))) - 1)
		third := p.mustGet(t, nil)
		require.True(t, third.Escape())
		first.Recycle()
		second.Recycle()
		third.Recycle()
	})

	t.Run("backstop reads GOMAXPROCS when set, not per escape", func(t *testing.T) {
		procs := runtime.GOMAXPROCS(0)
		var runnable atomic.Int64
		p := newStallTestPool(t, 1, 1, 1, time.Hour, func() (int64, bool) {
			return runnable.Load(), true
		})
		st := &p.admission.stall
		p.SetAdmissionEscapeBackstop(1)
		runnable.Store(int64(procs))
		assert.True(t, st.overBackstop())

		runtime.GOMAXPROCS(procs + 1)
		t.Cleanup(func() { runtime.GOMAXPROCS(procs) })
		assert.True(t, st.overBackstop(), "GOMAXPROCS is cached")
		p.SetAdmissionEscapeBackstop(1)
		assert.False(t, st.overBackstop(), "setting the backstop reads GOMAXPROCS again")
	})

	t.Run("refuses while admission is off and re-arms", func(t *testing.T) {
		p := openAdmissionTestPool(t, 2, nil, AdmissionConfig{
			Enabled:       true,
			Toggleable:    true,
			Tokens:        1,
			LongLane:      1,
			StallTimer:    true,
			StallMultiple: 1,
			MeanSeed:      time.Millisecond,
		})
		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer())
		require.NoError(t, p.SetAdmissionEnabled(false))
		require.Eventually(t, func() bool {
			return p.AdmissionEscapeRefusals()["admission_off"] >= 2
		}, 5*time.Second, time.Millisecond)
		assert.Equal(t, holdToken, conn.hold.Load())

		require.NoError(t, p.SetAdmissionEnabled(true))
		require.Eventually(t, func() bool {
			return conn.hold.Load() == holdEscaped
		}, 5*time.Second, time.Millisecond)
		conn.StopStallTimer()
		conn.Recycle()
	})

	t.Run("turning the stall timer off stops armed timers", func(t *testing.T) {
		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		conn := p.mustGet(t, nil)
		require.True(t, conn.StartStallTimer())
		s, gen := conn.stall, conn.stall.gen
		p.SetAdmissionStallTimer(false)
		assert.False(t, p.AdmissionStallTimer())
		conn.stalled(p.ConnPool, s, gen)
		assert.Equal(t, holdToken, conn.hold.Load())
		assert.False(t, s.armed)
		assert.Zero(t, p.AdmissionStallTimerFires())
		conn.StopStallTimer()
		assert.False(t, conn.StartStallTimer())

		p.SetAdmissionStallTimer(true)
		assert.True(t, conn.StartStallTimer())
		conn.StopStallTimer()
		conn.Recycle()
	})

	t.Run("arms nothing when it cannot escape", func(t *testing.T) {
		off := openAdmissionTestPool(t, 1, nil, AdmissionConfig{Enabled: true, Tokens: 1, LongLane: 1, StallMultiple: 2, MeanSeed: time.Hour})
		conn := off.mustGet(t, nil)
		assert.False(t, conn.StartStallTimer(), "stall timer off")
		assert.Nil(t, conn.stall)
		conn.Recycle()

		noMean := newStallTestPool(t, 1, 1, 1, 0, nil)
		conn = noMean.mustGet(t, nil)
		assert.False(t, conn.StartStallTimer(), "no deadline")
		conn.Recycle()

		p := newStallTestPool(t, 1, 1, 1, time.Hour, nil)
		conn = p.mustGet(t, nil)
		require.True(t, conn.Escape())
		assert.False(t, conn.StartStallTimer(), "no token")
		assert.Nil(t, conn.stall)
		conn.StopStallTimer()
		conn.Recycle()

		toggleable := newToggleableTestPool(t, 1, 1, false)
		toggleable.SetAdmissionStallTimer(true)
		toggleable.SetAdmissionStallMultiple(2)
		toggleable.admission.stall.meanNs.Store(math.Float64bits(float64(time.Hour)))
		conn = toggleable.mustGet(t, nil)
		assert.False(t, conn.StartStallTimer(), "admission off")
		conn.Recycle()

		var state TestState
		plain := NewPool(&Config[*TestConn]{Capacity: 1}).Open(newConnector(&state), nil)
		defer plain.Close()
		plain.SetAdmissionStallTimer(true)
		assert.False(t, plain.AdmissionStallTimer())
		unadmitted, err := plain.Get(t.Context(), nil)
		require.NoError(t, err)
		assert.False(t, unadmitted.StartStallTimer(), "no admission")
		unadmitted.RecordQueryTime(time.Second)
		unadmitted.Recycle()
		requireRefusals(t, admissionTestPool{ConnPool: plain}, nil)

		assert.False(t, (&Pooled[*TestConn]{}).StartStallTimer(), "not pooled")
	})
}

func TestAdmissionCalmMean(t *testing.T) {
	const tau = time.Second
	newState := func(decay time.Duration) *stallState {
		s := &stallState{}
		s.init(AdmissionConfig{MeanDecay: decay, MeanSeed: 10 * time.Millisecond})
		s.epoch = time.Now().Add(-time.Hour)
		return s
	}
	sampleAfter := func(s *stallState, dt, elapsed time.Duration) {
		s.lastNs.Store(int64(time.Since(s.epoch) - dt))
		s.sample(elapsed)
	}
	mean := func(s *stallState) float64 {
		return math.Float64frombits(s.meanNs.Load())
	}

	t.Run("decays with the time since the last sample", func(t *testing.T) {
		s := newState(tau)
		assert.Equal(t, float64(10*time.Millisecond), mean(s), "seed")

		sampleAfter(s, tau/20, 110*time.Millisecond)
		want := 10e6 + (1-math.Exp(-0.05))*100e6
		assert.InDelta(t, want, mean(s), 1e5)

		before := mean(s)
		s.sample(time.Second)
		assert.InDelta(t, before, mean(s), 1e5, "a sample right after another barely moves the mean")

		before = mean(s)
		sampleAfter(s, 100*tau, 50*time.Millisecond)
		assert.InDelta(t, before+maxSampleWeight*(50e6-before), mean(s), 1e3, "a sample long after the last one moves the mean by at most maxSampleWeight")
		assert.EqualValues(t, 3, s.samples.Load())
	})

	t.Run("caps the weight of one sample", func(t *testing.T) {
		for _, dt := range []time.Duration{tau / 2, tau, 1000 * tau, 24 * time.Hour} {
			s := newState(tau)
			sampleAfter(s, dt, 1010*time.Millisecond)
			assert.InDelta(t, 10e6+maxSampleWeight*1000e6, mean(s), 1e3, "dt %v", dt)
		}
		s := newState(tau)
		for range 3 {
			sampleAfter(s, time.Hour, 1010*time.Millisecond)
		}
		assert.InDelta(t, 1010e6-math.Pow(1-maxSampleWeight, 3)*1000e6, mean(s), 1e3, "each sample moves the mean a capped step")
	})

	t.Run("no decay takes the latest sample", func(t *testing.T) {
		s := newState(0)
		s.sample(7 * time.Millisecond)
		assert.Equal(t, float64(7*time.Millisecond), mean(s))
		s.sample(3 * time.Millisecond)
		assert.Equal(t, float64(3*time.Millisecond), mean(s))
	})

	t.Run("samples only token holders while calm", func(t *testing.T) {
		p := newStallTestPool(t, 4, 2, 2, 10*time.Millisecond, nil)
		p.admission.stall.epoch = time.Now().Add(-time.Hour)
		assert.Equal(t, 10*time.Millisecond, p.AdmissionCalmMean())

		first := p.mustGet(t, nil)
		first.RecordQueryTime(70 * time.Millisecond)
		assert.EqualValues(t, 1, p.AdmissionCalmSamples())
		assert.InDelta(t, float64(16*time.Millisecond), float64(p.AdmissionCalmMean()), 1e3, "the first sample after a long calm-free hour moves the seed a capped step")
		calm := p.AdmissionCalmMean()

		second := p.mustGet(t, nil)
		first.RecordQueryTime(time.Second)
		assert.EqualValues(t, 2, p.AdmissionCalmSamples(), "every token is in use, but the one other query is below the limit")

		require.True(t, second.Escape())
		second.RecordQueryTime(time.Second)
		assert.EqualValues(t, 2, p.AdmissionCalmSamples(), "an escaped query isn't sampled")
		first.RecordQueryTime(time.Second)
		assert.EqualValues(t, 3, p.AdmissionCalmSamples(), "an escaped query counts as one other in flight")

		third := p.mustGet(t, nil)
		first.RecordQueryTime(time.Second)
		third.RecordQueryTime(time.Second)
		assert.EqualValues(t, 3, p.AdmissionCalmSamples(), "the other queries in flight fill the token limit")

		third.Recycle()
		first.RecordQuerySince(time.Now().Add(-time.Second))
		assert.EqualValues(t, 4, p.AdmissionCalmSamples())
		assert.Greater(t, p.AdmissionCalmMean(), calm)
		second.Recycle()
		first.Recycle()
	})

	t.Run("a token limit of 1 samples its only query", func(t *testing.T) {
		p := newStallTestPool(t, 2, 1, 1, 10*time.Millisecond, nil)
		conn := p.mustGet(t, nil)
		conn.RecordQueryTime(time.Second)
		conn.RecordQuerySince(time.Now())
		assert.EqualValues(t, 2, p.AdmissionCalmSamples())

		require.True(t, conn.Escape())
		other := p.mustGet(t, nil)
		other.RecordQueryTime(time.Second)
		assert.EqualValues(t, 2, p.AdmissionCalmSamples(), "the escaped query fills the token limit")
		other.Recycle()
		conn.Recycle()
	})

	t.Run("does not sample while borrowers wait", func(t *testing.T) {
		p := newStallTestPool(t, 1, 2, 1, 10*time.Millisecond, nil)
		conn := p.mustGet(t, nil)
		waiting := p.getAsync(t.Context(), nil)
		p.waitForWaiters(t, 1)
		conn.RecordQueryTime(time.Second)
		assert.Zero(t, p.AdmissionCalmSamples())
		assert.Equal(t, 10*time.Millisecond, p.AdmissionCalmMean(), "the mean holds with no calm samples")
		conn.Recycle()
		requireServed(t, waiting).Recycle()
	})

	t.Run("does not sample while admission is off", func(t *testing.T) {
		p := newToggleableTestPool(t, 1, 1, false)
		conn := p.mustGet(t, nil)
		conn.RecordQueryTime(time.Second)
		assert.Zero(t, p.AdmissionCalmSamples())
		conn.Recycle()
	})
}

// fakeLoadavgFile serves content until *err is set.
type fakeLoadavgFile struct {
	content string
	err     *error
	closed  bool
}

func (f *fakeLoadavgFile) ReadAt(b []byte, off int64) (int, error) {
	if *f.err != nil {
		return 0, *f.err
	}
	return copy(b, f.content[off:]), io.EOF
}

func (f *fakeLoadavgFile) Close() error {
	f.closed = true
	return nil
}

func TestLoadavgReader(t *testing.T) {
	t.Run("parse", func(t *testing.T) {
		for in, want := range map[string]int64{
			"0.52 0.58 0.59 3/1234 5678\n": 3,
			"12.00 9.50 8.25 147/2048 999": 147,
		} {
			got, ok := parseLoadavgRunnable([]byte(in))
			assert.True(t, ok, in)
			assert.Equal(t, want, got, in)
		}
		for _, in := range []string{"", "0.52 0.58 0.59", "0.52 0.58 0.59 x/1234 5678", "0.52 0.58 0.59 3", "0.52 0.58 0.59 /1234"} {
			_, ok := parseLoadavgRunnable([]byte(in))
			assert.False(t, ok, in)
		}
	})

	t.Run("reads a kept-open file and caches it", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loadavg")
		require.NoError(t, os.WriteFile(path, []byte("1.00 1.00 1.00 7/100 1\n"), 0o600))
		r := newLoadavgReader(path)
		t.Cleanup(func() { r.file.Close() })

		v, ok := r.runnable()
		require.True(t, ok)
		assert.EqualValues(t, 7, v)

		require.NoError(t, os.WriteFile(path, []byte("1.00 1.00 1.00 9/100 1\n"), 0o600))
		r.readAt.Store(int64(time.Since(r.epoch)) + 1)
		v, _ = r.runnable()
		assert.EqualValues(t, 7, v, "cached")
		r.readAt.Store(1)
		v, _ = r.runnable()
		assert.EqualValues(t, 9, v)

		allocs := testing.AllocsPerRun(100, func() {
			r.readAt.Store(1)
			r.runnable()
		})
		assert.Zero(t, allocs)
	})

	t.Run("unreadable", func(t *testing.T) {
		r := newLoadavgReader(filepath.Join(t.TempDir(), "missing"))
		_, ok := r.runnable()
		assert.False(t, ok)
		r.readAt.Store(1)
		_, ok = r.runnable()
		assert.False(t, ok)
	})

	t.Run("retries the open and reopens after a read error", func(t *testing.T) {
		var opens int
		var openErr, readErr error
		var files []*fakeLoadavgFile
		r := newLoadavgReader("loadavg")
		r.epoch = time.Now().Add(-time.Hour)
		r.reopenAfter = time.Hour
		r.open = func(path string) (loadavgFile, error) {
			opens++
			if openErr != nil {
				return nil, openErr
			}
			f := &fakeLoadavgFile{content: "1.00 1.00 1.00 5/100 1\n", err: &readErr}
			files = append(files, f)
			return f, nil
		}
		read := func() (int64, bool) {
			r.readAt.Store(1)
			return r.runnable()
		}

		openErr = os.ErrNotExist
		_, ok := read()
		assert.False(t, ok)
		_, ok = read()
		assert.False(t, ok)
		assert.Equal(t, 1, opens, "a failed open isn't retried until the backoff passes")

		openErr = nil
		r.openAt = 0
		v, ok := read()
		require.True(t, ok, "the open is retried once the backoff passes")
		assert.EqualValues(t, 5, v)
		assert.Equal(t, 2, opens)
		read()
		assert.Equal(t, 2, opens, "the file is kept open")

		readErr = os.ErrClosed
		_, ok = read()
		assert.False(t, ok)
		assert.True(t, files[0].closed, "a read error closes the file")
		readErr = nil
		_, ok = read()
		assert.False(t, ok, "the reopen waits for the backoff")
		assert.Equal(t, 2, opens)

		r.openAt = 0
		v, ok = read()
		require.True(t, ok)
		assert.EqualValues(t, 5, v)
		assert.Equal(t, 3, opens, "the file is reopened after a read error")
		assert.False(t, files[1].closed)
	})

	t.Run("host", func(t *testing.T) {
		if _, err := os.Stat("/proc/loadavg"); err != nil {
			t.Skip("no /proc/loadavg")
		}
		v, ok := hostRunnable()
		assert.True(t, ok)
		assert.Positive(t, v, "this thread is runnable")
	})
}
