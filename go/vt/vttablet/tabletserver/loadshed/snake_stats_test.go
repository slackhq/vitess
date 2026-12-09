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
	multiCounters map[string]*stats.CountersWithMultiLabels
}

func newFakeExporter() *fakeExporter {
	return &fakeExporter{
		counters:      make(map[string]func() int64),
		histograms:    make(map[string]*stats.Histogram),
		multiCounters: make(map[string]*stats.CountersWithMultiLabels),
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

func (e *fakeExporter) NewCountersWithMultiLabels(name, help string, labels []string) *stats.CountersWithMultiLabels {
	c := stats.NewCountersWithMultiLabels("", help, labels)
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
	snake.q.nowNs = clock.nowFunc
	exporter := newFakeExporter()
	PublishStats(exporter, "SnakeTest", snake)
	return snake, clock, exporter
}

func TestPublishStatsRegistersIsolatedMetrics(t *testing.T) {
	exporter := newFakeExporter()
	for _, prefix := range []string{"SnakeOltpRead", "SnakeDml"} {
		PublishStats(exporter, prefix, NewSnake[string](defaultSnakeConfig()))
		for _, suffix := range []string{"ShedCount", "DroppingNanosTotal", "InitialTargetShadow20xCensoredCount"} {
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
	assert.Len(t, exporter.counters, 6)
	assert.Len(t, exporter.histograms, 14)
}

func TestPublishLongWaitStatsExtendsTimeBuckets(t *testing.T) {
	exporter := newFakeExporter()
	short := NewSnake[string](defaultSnakeConfig())
	long := NewSnake[string](defaultSnakeConfig())
	PublishStats(exporter, "SnakeShort", short)
	PublishLongWaitStats(exporter, "SnakeLong", long)

	// The long-wait cutoffs extend the default ones, so buckets shared by both
	// keep the same boundaries.
	for _, suffix := range []string{"SojournNs", "IntervalObservedNs"} {
		shortCutoffs := exporter.histograms["SnakeShort"+suffix].Cutoffs()
		longCutoffs := exporter.histograms["SnakeLong"+suffix].Cutoffs()
		assert.Equal(t, int64(500*time.Millisecond), shortCutoffs[len(shortCutoffs)-1], suffix)
		assert.Equal(t, int64(60*time.Second), longCutoffs[len(longCutoffs)-1], suffix)
		assert.Equal(t, shortCutoffs, longCutoffs[:len(shortCutoffs)], suffix)
		assert.Contains(t, longCutoffs, int64(time.Second), suffix)
	}
	assert.Same(t, exporter.histograms["SnakeLongSojournNs"], long.sojourn)
	assert.Same(t, exporter.histograms["SnakeLongIntervalObservedNs"], long.interval)

	// Timer lag measures scheduling delay, not waits, so it keeps the default
	// cutoffs. The count histograms do not depend on time at all.
	for _, suffix := range []string{"DropTimerLagNs", "QueueLenObserved", "DroppableLenObserved", "DropCountObserved", "InitialTargetShadow20xMs"} {
		assert.Equal(t, exporter.histograms["SnakeShort"+suffix].Cutoffs(), exporter.histograms["SnakeLong"+suffix].Cutoffs(), suffix)
	}

	// A 30s wait lands in a finite bucket instead of +Inf.
	for prefix, wantInf := range map[string]int64{"SnakeShort": 1, "SnakeLong": 0} {
		sojourn := exporter.histograms[prefix+"SojournNs"]
		sojourn.Add(int64(30 * time.Second))
		buckets := sojourn.Buckets()
		assert.Equal(t, wantInf, buckets[len(buckets)-1], prefix)
	}
}

func TestPublishStatsShedCountTracksDropsNotCancellation(t *testing.T) {
	snake, clock, exporter := newStatsTestSnake()
	shedCount := exporter.counters["SnakeTestShedCount"]

	cancelled, _ := snake.Enqueue("cancelled", 1, "")
	removed := snake.Cancel(cancelled)
	require.True(t, removed)
	assert.Zero(t, shedCount())

	for range keepDroppableFloor + 2 {
		snake.Enqueue("", 1, "")
	}
	clock.advance(20)
	dropped := snake.LockedDropTimerFired(snake.dropTimerGen)

	require.NotEmpty(t, dropped)
	assert.Equal(t, int64(len(dropped)), shedCount())
}

func TestPublishStatsRecordsQueueObservations(t *testing.T) {
	snake, clock, exporter := newStatsTestSnake()

	snake.EnqueueExisting("existing", PriorityUndroppable)
	snake.Enqueue("droppable", 1, "")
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
	snake.LockedDropTimerFired(snake.dropTimerGen)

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
