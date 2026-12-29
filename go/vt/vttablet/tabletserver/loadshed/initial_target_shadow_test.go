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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func defaultSnakeConfig() SnakeConfig {
	return SnakeConfig{CoDel: defaultTestConfig()}
}

func lockedEnqueueShadowTestRequest(s *Snake[struct{}], priority int) *Request[struct{}] {
	req := newRequest(struct{}{}, priority)
	s.q.enqueueIf(req, s.loadsheddingAllowed())
	return req
}

func TestInitialTargetShadow_SmallestHittingCandidate(t *testing.T) {
	var tracker initialTargetShadowTracker
	require.True(t, tracker.start(0))

	sojourn := int64(6 * time.Millisecond)
	outcome := tracker.observe(int64(150*time.Millisecond), &sojourn, false)
	assert.False(t, outcome.completed)

	outcome = tracker.observe(initialTargetShadowMaxIntervalNs, nil, false)
	require.True(t, outcome.completed)
	assert.Equal(t, int64(10*time.Millisecond), outcome.requiredTargetNs)
}

func TestInitialTargetShadow_StrictBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name       string
		atNs       int64
		sojournNs  int64
		wantTarget int64
	}{
		{
			name:       "deadline equality misses",
			atNs:       int64(100 * time.Millisecond),
			sojournNs:  int64(4 * time.Millisecond),
			wantTarget: int64(10 * time.Millisecond),
		},
		{
			name:       "target equality misses",
			atNs:       int64(99 * time.Millisecond),
			sojournNs:  int64(5 * time.Millisecond),
			wantTarget: int64(10 * time.Millisecond),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tracker initialTargetShadowTracker
			require.True(t, tracker.start(0))

			outcome := tracker.observe(tc.atNs, &tc.sojournNs, false)
			assert.False(t, outcome.completed)

			outcome = tracker.observe(initialTargetShadowMaxIntervalNs, nil, false)
			require.True(t, outcome.completed)
			assert.Equal(t, tc.wantTarget, outcome.requiredTargetNs)
		})
	}
}

func TestInitialTargetShadow_NaturalDrainHits(t *testing.T) {
	var tracker initialTargetShadowTracker
	require.True(t, tracker.start(0))

	outcome := tracker.observe(int64(99*time.Millisecond), nil, true)

	require.True(t, outcome.completed)
	assert.Equal(t, int64(5*time.Millisecond), outcome.requiredTargetNs)
	assert.False(t, tracker.active)
	assert.False(t, tracker.waitingForDrain)
}

func TestInitialTargetShadow_DrainAtDeadlineMissesCandidate(t *testing.T) {
	var tracker initialTargetShadowTracker
	require.True(t, tracker.start(0))

	outcome := tracker.observe(int64(100*time.Millisecond), nil, true)

	require.True(t, outcome.completed)
	assert.Equal(t, int64(10*time.Millisecond), outcome.requiredTargetNs)
}

func TestInitialTargetShadow_AllCandidatesMiss(t *testing.T) {
	var tracker initialTargetShadowTracker
	require.True(t, tracker.start(0))

	outcome := tracker.observe(initialTargetShadowMaxIntervalNs, nil, false)

	require.True(t, outcome.completed)
	assert.Equal(t, initialTargetShadowMissNs, outcome.requiredTargetNs)
	assert.True(t, tracker.waitingForDrain)
	assert.False(t, tracker.start(outcome.requiredTargetNs))

	tracker.observe(outcome.requiredTargetNs, nil, true)
	assert.False(t, tracker.waitingForDrain)
	assert.True(t, tracker.start(outcome.requiredTargetNs))
}

func TestInitialTargetShadow_DeadlineCompletesAtMaximumWindow(t *testing.T) {
	var tracker initialTargetShadowTracker
	require.True(t, tracker.start(0))

	outcome := tracker.observe(initialTargetShadowMaxIntervalNs, nil, false)

	assert.True(t, outcome.completed)
	assert.Equal(t, initialTargetShadowMissNs, outcome.requiredTargetNs)
}

func TestInitialTargetShadow_ShadowModeRecordsBurst(t *testing.T) {
	var now atomic.Int64
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)
	s.clockFunc = now.Load

	exp := newFakeExporter()
	PublishStats(exp, "SnakeOltpRead", s)
	histogram := exp.histograms["SnakeOltpReadInitialTargetShadow20xMs"]
	require.NotNil(t, histogram)
	assert.Equal(t, []int64{5, 10, 20, 40, 80, 160, 320, 640}, histogram.Cutoffs())

	_, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.True(t, s.initialTargetShadow.active)

	now.Store(int64(101 * time.Millisecond))
	_, ok, dropped := s.Dequeue()
	require.True(t, ok)
	require.Empty(t, dropped)

	// At 101ms, the 5ms candidate has expired but the 10ms candidate has not.
	assert.Equal(t, int64(1), histogram.Count())
	assert.Equal(t, int64(1), histogram.Counts()["10"])
	assert.Equal(t, int64(10), histogram.Total())
	assert.Equal(t, int64(0), s.ShedCount())
}

func TestInitialTargetShadow_ShadowModeDoesNotRunCoDel(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)

	_, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.True(t, s.initialTargetShadow.active)

	assert.False(t, s.dropTimerArmed)
	assert.False(t, s.q.dropping)
	assert.Zero(t, s.q.dropNextNs)
	assert.Equal(t, 1, s.q.count)
	assert.Zero(t, s.interval.Count())
	assert.Zero(t, s.dropCount.Count())
}

func TestInitialTargetShadow_OffModeRunsNeitherCoDelNorShadow(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeOff }
	s := NewSnake[struct{}](cfg)

	_, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.Equal(t, 1, s.q.droppableLen)

	assert.False(t, s.dropTimerArmed)
	assert.False(t, s.shadowTimerArmed)
	assert.False(t, s.initialTargetShadow.active)
	assert.Zero(t, s.initialTargetShadowRequired.Count())
}

func TestInitialTargetShadow_StartsIndependentlyOfControllerCount(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)

	s.q.count = 2
	req := lockedEnqueueShadowTestRequest(s, 1)
	s.lockedStartInitialTargetShadow(req)

	assert.True(t, s.initialTargetShadow.active)
}

func TestInitialTargetShadow_StartsAtBacklogTransition(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)
	clock := newTestClock()
	clock.advance(time.Millisecond.Nanoseconds())
	s.clockFunc = clock.nowFunc

	req := lockedEnqueueShadowTestRequest(s, 1)
	clock.advance(time.Millisecond.Nanoseconds())
	s.lockedStartInitialTargetShadow(req)

	assert.Equal(t, int64(time.Millisecond), s.initialTargetShadow.startedAtNs)
}

func TestInitialTargetShadow_RuntimeDisableDoesNotStartWithExistingBacklog(t *testing.T) {
	var enabled atomic.Bool
	enabled.Store(true)
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode {
		if enabled.Load() {
			return ModeEnabled
		}
		return ModeShadow
	}
	s := NewSnake[struct{}](cfg)

	first := lockedEnqueueShadowTestRequest(s, 1)
	s.lockedStartInitialTargetShadow(first)
	enabled.Store(false)
	second := lockedEnqueueShadowTestRequest(s, 1)
	s.lockedStartInitialTargetShadow(second)

	assert.False(t, s.initialTargetShadow.active)
}

func TestInitialTargetShadow_EnabledCoDelCannotRecordShadowSample(t *testing.T) {
	var enabled atomic.Bool
	enabled.Store(true)
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode {
		if enabled.Load() {
			return ModeEnabled
		}
		return ModeShadow
	}
	s := NewSnake[struct{}](cfg)

	lockedEnqueueShadowTestRequest(s, 1)
	require.True(t, s.initialTargetShadow.start(s.clockFunc()))
	s.lockedObserveInitialTargetShadow(nil)

	assert.Equal(t, int64(0), s.initialTargetShadowRequired.Count())
	assert.Equal(t, int64(1), s.initialTargetShadowCensored.Load())
}

func TestInitialTargetShadow_LeavingShadowForOffCensorsBurst(t *testing.T) {
	var shadowing atomic.Bool
	shadowing.Store(true)
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode {
		if shadowing.Load() {
			return ModeShadow
		}
		return ModeOff
	}
	s := NewSnake[struct{}](cfg)
	s.clockFunc = func() int64 { return 0 }

	_, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.True(t, s.initialTargetShadow.active)
	require.True(t, s.shadowTimerArmed)
	shadowing.Store(false)
	assert.Len(t, s.Drain(), 1)

	assert.False(t, s.initialTargetShadow.active)
	assert.False(t, s.initialTargetShadow.waitingForDrain)
	assert.False(t, s.shadowTimerArmed)
	assert.Equal(t, int64(0), s.initialTargetShadowRequired.Count())
	assert.Equal(t, int64(1), s.initialTargetShadowCensored.Load())
}

func TestInitialTargetShadow_LeavingShadowClearsWaitingForDrain(t *testing.T) {
	var shadowing atomic.Bool
	shadowing.Store(true)
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode {
		if shadowing.Load() {
			return ModeShadow
		}
		return ModeOff
	}
	s := NewSnake[struct{}](cfg)

	s.initialTargetShadow.reset(true)

	shadowing.Store(false)
	s.lockedObserveInitialTargetShadow(nil)
	assert.False(t, s.initialTargetShadow.waitingForDrain)

	shadowing.Store(true)
	req := lockedEnqueueShadowTestRequest(s, 1)
	s.lockedStartInitialTargetShadow(req)
	assert.True(t, s.initialTargetShadow.active)
	s.lockedStopShadowTimer()
}

func TestInitialTargetShadow_DeadlineTimerCompletesWithoutTraffic(t *testing.T) {
	var now atomic.Int64
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)
	s.clockFunc = now.Load

	exp := newFakeExporter()
	PublishStats(exp, "SnakeOltpRead", s)
	histogram := exp.histograms["SnakeOltpReadInitialTargetShadow20xMs"]
	require.NotNil(t, histogram)

	_, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.True(t, s.shadowTimerArmed)

	now.Store(initialTargetShadowMaxIntervalNs)
	s.LockedShadowTimerFired()

	assert.Equal(t, int64(1), histogram.Count())
	assert.Equal(t, int64(1), histogram.Counts()["inf"])
}

func TestInitialTargetShadow_MemoryPressureCensorsBurst(t *testing.T) {
	for _, tc := range []struct {
		name     string
		priority int
		replace  bool
	}{
		{name: "priority zero replaces", priority: PriorityUndroppable, replace: true},
		{name: "same priority replaces", priority: 1, replace: true},
		{name: "lower priority rejected", priority: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var now atomic.Int64
			cfg := defaultSnakeConfig()
			cfg.Mode = func() Mode { return ModeShadow }
			s := NewSnake[int](cfg)
			s.clockFunc = now.Load
			s.q.nowNs = now.Load

			exp := newFakeExporter()
			PublishStats(exp, "SnakeOltpRead", s)
			histogram := exp.histograms["SnakeOltpReadInitialTargetShadow20xMs"]
			censored := exp.counters["SnakeOltpReadInitialTargetShadow20xCensoredCount"]

			s.Enqueue(0, 1)
			now.Store(int64(50 * time.Millisecond))
			_, replaced := s.DropForMemoryPressure(tc.priority)
			require.Equal(t, tc.replace, replaced)
			if replaced {
				s.Enqueue(1, tc.priority)
			}
			assert.False(t, s.shadowTimerArmed)
			assert.Zero(t, histogram.Count())
			assert.EqualValues(t, 1, censored())

			s.Dequeue()
			assert.Zero(t, histogram.Count())
			assert.EqualValues(t, 1, censored())

			s.Enqueue(2, 1)
			now.Add(int64(time.Millisecond))
			s.Dequeue()
			assert.EqualValues(t, 1, histogram.Counts()["5"])
		})
	}
}

func TestInitialTargetShadow_MemoryReplacementCannotStartBurst(t *testing.T) {
	var now atomic.Int64
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[string](cfg)
	s.clockFunc = now.Load
	s.q.nowNs = now.Load

	s.EnqueueExisting("migrated", 70)
	require.False(t, s.initialTargetShadow.active)
	victim, ok := s.DropForMemoryPressure(1)
	require.True(t, ok)
	require.Equal(t, "migrated", victim)
	s.Enqueue("replacement", 1)
	assert.False(t, s.shadowTimerArmed)
	assert.True(t, s.initialTargetShadow.waitingForDrain)
	s.Dequeue()
	assert.Zero(t, s.initialTargetShadowRequired.Count())

	s.Enqueue("next burst", 1)
	now.Add(int64(time.Millisecond))
	s.Dequeue()
	assert.EqualValues(t, 1, s.initialTargetShadowRequired.Counts()["5"])
}

func TestInitialTargetShadow_FinalCancellationCountsAsDrain(t *testing.T) {
	var now atomic.Int64
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[struct{}](cfg)
	s.clockFunc = now.Load

	exp := newFakeExporter()
	PublishStats(exp, "SnakeOltpRead", s)
	histogram := exp.histograms["SnakeOltpReadInitialTargetShadow20xMs"]
	require.NotNil(t, histogram)

	req, dropped := s.Enqueue(struct{}{}, 1)
	require.Empty(t, dropped)
	require.True(t, s.initialTargetShadow.active)

	now.Store(int64(99 * time.Millisecond))
	cancelled := s.Cancel(req)
	require.True(t, cancelled)

	assert.Equal(t, int64(1), histogram.Count())
	assert.Equal(t, int64(1), histogram.Counts()["5"])
	assert.Equal(t, int64(5), histogram.Total())
}
