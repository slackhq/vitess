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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/stats"
)

// fakeExporter avoids global metric registration.
type fakeExporter struct {
	counters      map[string]func() int64
	histograms    map[string]*stats.Histogram
	multiCounters map[string]*stats.CountersFuncWithMultiLabels
}

func newFakeExporter() *fakeExporter {
	return &fakeExporter{
		counters:      make(map[string]func() int64),
		histograms:    make(map[string]*stats.Histogram),
		multiCounters: make(map[string]*stats.CountersFuncWithMultiLabels),
	}
}

func (e *fakeExporter) NewCounterFunc(name, _ string, f func() int64) *stats.CounterFunc {
	e.counters[name] = f
	return nil
}

func (e *fakeExporter) NewHistogram(name, help string, cutoffs []int64) *stats.Histogram {
	h := stats.NewHistogram("", help, cutoffs)
	e.histograms[name] = h
	return h
}

func (e *fakeExporter) NewCountersFuncWithMultiLabels(name, help string, labels []string, sample func() map[string]int64) *stats.CountersFuncWithMultiLabels {
	c := stats.NewCountersFuncWithMultiLabels("", help, labels, sample)
	e.multiCounters[name] = c
	return c
}

func newStatsTestSnake() (*Snake[string], *testClock, *fakeExporter) {
	clock := newTestClock()
	clock.now = 1
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeEnabled }
	cfg.CoDel.IntervalNs = func() int64 { return 10 }
	cfg.CoDel.TargetNs = func() int64 { return 1 }
	cfg.CoDel.MinDropDelayNs = func() int64 { return 1 }
	snake := NewSnake[string](cfg)
	snake.clockFunc = clock.nowFunc
	exporter := newFakeExporter()
	PublishStats(exporter, "SnakeTest", snake)
	return snake, clock, exporter
}

func BenchmarkSnakeEnqueueWithPriorityStats(b *testing.B) {
	for _, scrape := range []bool{false, true} {
		name := "without_scrape"
		if scrape {
			name = "with_scrape"
		}
		b.Run(name, func(b *testing.B) {
			snake, _, exporter := newStatsTestSnake()
			if scrape {
				counter := exporter.multiCounters["SnakeTestQueuedByPriority"]
				done := make(chan struct{})
				stopped := make(chan struct{})
				go func() {
					defer close(stopped)
					for {
						select {
						case <-done:
							return
						default:
							counter.Counts()
						}
					}
				}()
				defer func() { close(done); <-stopped }()
			}
			b.ReportAllocs()
			for b.Loop() {
				req, _ := snake.Enqueue("", numPriorityBuckets)
				snake.Cancel(req)
			}
		})
	}
}

func TestPublishStatsRegistersIsolatedMetrics(t *testing.T) {
	exporter := newFakeExporter()
	for _, prefix := range []string{"SnakeOltpRead", "SnakeDml"} {
		PublishStats(exporter, prefix, NewSnake[string](defaultSnakeConfig()))
		for _, suffix := range []string{
			"ShedCount",
			"MemoryPressureDropCount",
			"MemoryPressureRejectCount",
			"DroppingNanosTotal",
			"InitialTargetShadow20xCensoredCount",
		} {
			assert.Contains(t, exporter.counters, prefix+suffix)
		}
		for _, suffix := range []string{
			"SojournNs",
			"QueueLenObserved",
			"DroppableLenObserved",
			"IntervalObservedNs",
			"DropCountObserved",
			"DropTimerLagNs",
			"InitialTargetShadow20xMs",
		} {
			assert.Contains(t, exporter.histograms, prefix+suffix)
		}
	}
	assert.Len(t, exporter.counters, 10)
	assert.Len(t, exporter.histograms, 14)
}

func TestPublishStatsShedCountTracksDropsNotCancellation(t *testing.T) {
	snake, clock, exporter := newStatsTestSnake()
	shedCount := exporter.counters["SnakeTestShedCount"]

	cancelled, _ := snake.Enqueue("cancelled", 1)
	removed := snake.Cancel(cancelled)
	require.True(t, removed)
	assert.Zero(t, shedCount())

	for range keepDroppableFloor + 2 {
		snake.Enqueue("", 1)
	}
	clock.advance(20)
	dropped := snake.LockedDropTimerFired()

	require.NotEmpty(t, dropped)
	assert.Equal(t, int64(len(dropped)), shedCount())
	assert.Zero(t, exporter.counters["SnakeTestMemoryPressureDropCount"]())
	assert.Zero(t, exporter.counters["SnakeTestMemoryPressureRejectCount"]())
}

func TestPublishStatsTracksMemoryPressureOutcomes(t *testing.T) {
	snake, _, exporter := newStatsTestSnake()
	dropCount := exporter.counters["SnakeTestMemoryPressureDropCount"]
	rejectCount := exporter.counters["SnakeTestMemoryPressureRejectCount"]
	require.NotNil(t, dropCount)
	require.NotNil(t, rejectCount)
	assert.Zero(t, dropCount())
	assert.Zero(t, rejectCount())

	snake.cfg.DefaultPriority = 75
	queuedByPriority := exporter.multiCounters["SnakeTestQueuedByPriority"]
	dropByPriority := exporter.multiCounters["SnakeTestMemoryPressureDropByPriority"]
	rejectByPriority := exporter.multiCounters["SnakeTestMemoryPressureRejectByPriority"]
	require.NotNil(t, dropByPriority)
	require.NotNil(t, rejectByPriority)
	snake.Enqueue("queued", 50)
	for _, priority := range []int{100, -1} {
		_, ok := snake.DropForMemoryPressure(priority)
		require.False(t, ok)
	}
	assert.Zero(t, dropCount())
	assert.EqualValues(t, 2, rejectCount())
	assert.Equal(t, map[string]int64{"50": 1}, queuedByPriority.Counts())
	assert.Equal(t, map[string]int64{"75": 1, "100": 1}, rejectByPriority.Counts())
	assert.Empty(t, dropByPriority.Counts())

	victim, ok := snake.DropForMemoryPressure(1)
	require.True(t, ok)
	assert.Equal(t, "queued", victim)
	assert.EqualValues(t, 1, dropCount())
	assert.EqualValues(t, 2, rejectCount())

	snake.Enqueue("replacement", 1)
	snake.Enqueue("default priority", -1)
	snake.EnqueueExisting("migrated", -1)
	assert.Zero(t, exporter.counters["SnakeTestShedCount"]())
	assert.Empty(t, exporter.multiCounters["SnakeTestShedByPriority"].Counts())
	assert.Equal(t, map[string]int64{"1": 1, "50": 1, "75": 1}, queuedByPriority.Counts())
	assert.Equal(t, map[string]int64{"50": 1}, dropByPriority.Counts())

	snake.Drain()
	_, ok = snake.DropForMemoryPressure(PriorityUndroppable)
	require.False(t, ok)
	snake.Enqueue("priority zero", PriorityUndroppable)
	victim, ok = snake.DropForMemoryPressure(PriorityUndroppable)
	require.True(t, ok)
	assert.Equal(t, "priority zero", victim)
	assert.Equal(t, map[string]int64{"0": 1, "50": 1}, dropByPriority.Counts())
	assert.Equal(t, map[string]int64{"0": 1, "75": 1, "100": 1}, rejectByPriority.Counts())
}

func TestPublishStatsRecordsQueueObservations(t *testing.T) {
	snake, clock, exporter := newStatsTestSnake()

	snake.EnqueueExisting("existing", PriorityUndroppable)
	snake.Enqueue("droppable", 1)
	clock.advance(25)
	value, ok, _ := snake.Dequeue()

	require.True(t, ok)
	assert.Equal(t, "existing", value)
	assert.Equal(t, int64(25), exporter.histograms["SnakeTestSojournNs"].Total())
	assert.Positive(t, exporter.histograms["SnakeTestQueueLenObserved"].Count())
	assert.Positive(t, exporter.histograms["SnakeTestDroppableLenObserved"].Count())
	assert.Positive(t, exporter.histograms["SnakeTestIntervalObservedNs"].Count())
	assert.Positive(t, exporter.histograms["SnakeTestDropCountObserved"].Count())
}

func TestNewSnakeInitializesDistributionMetrics(t *testing.T) {
	snake := NewSnake[string](defaultSnakeConfig())
	assert.NotContains(t, []*stats.Histogram{
		snake.sojourn,
		snake.queueLen,
		snake.droppableLen,
		snake.interval,
		snake.dropCount,
		snake.timerLag,
		snake.initialTargetShadowRequired,
	}, nil)
}

func TestPublishStatsRecordsDropTimerLag(t *testing.T) {
	snake, clock, exporter := newStatsTestSnake()

	snake.lockedScheduleDropTimer(int64(10 * time.Millisecond))
	clock.advance(int64(14 * time.Millisecond))
	snake.LockedDropTimerFired()

	lag := exporter.histograms["SnakeTestDropTimerLagNs"]
	assert.Equal(t, int64(1), lag.Count())
	assert.Equal(t, int64(4*time.Millisecond), lag.Total())
}

func TestDroppingNanosIntegratesExactly(t *testing.T) {
	snake, clock, _ := newStatsTestSnake()

	clock.now = 100
	snake.q.dropping = true
	snake.lockedObserveDropping()
	clock.now = 250
	assert.Equal(t, int64(150), snake.DroppingNanos())

	clock.now = 400
	snake.q.dropping = false
	snake.lockedObserveDropping()
	assert.Equal(t, int64(300), snake.DroppingNanos())

	clock.now = 1000
	snake.q.dropping = true
	snake.lockedObserveDropping()
	clock.now = 1100
	snake.q.dropping = false
	snake.lockedObserveDropping()
	assert.Equal(t, int64(400), snake.DroppingNanos())
}
