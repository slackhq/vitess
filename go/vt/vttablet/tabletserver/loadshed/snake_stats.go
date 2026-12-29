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
	"strconv"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/stats"
)

// statsExporter prevents a servenv dependency while letting tests capture metric registrations.
type statsExporter interface {
	NewCounterFunc(name, help string, f func() int64) *stats.CounterFunc
	NewHistogram(name, help string, cutoffs []int64) *stats.Histogram
	NewCountersFuncWithMultiLabels(name, help string, labels []string, sample func() map[string]int64) *stats.CountersFuncWithMultiLabels
}

type priorityCounters [numPriorityBuckets + 1]atomic.Int64

func (c *priorityCounters) counts() map[string]int64 {
	counts := make(map[string]int64)
	for priority := range c {
		if count := c[priority].Load(); count != 0 {
			counts[strconv.Itoa(priority)] = count
		}
	}
	return counts
}

var loadshedBucketCutoffs = durationNanos(
	500*time.Nanosecond,
	time.Microsecond,
	10*time.Microsecond,
	50*time.Microsecond,
	200*time.Microsecond,
	time.Millisecond,
	5*time.Millisecond,
	20*time.Millisecond,
	100*time.Millisecond,
	500*time.Millisecond,
)

var intervalBucketCutoffs = loadshedBucketCutoffs

var lengthBucketCutoffs = []int64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}

func durationNanos(ds ...time.Duration) []int64 {
	out := make([]int64, len(ds))
	for i, d := range ds {
		out[i] = d.Nanoseconds()
	}
	return out
}

// PublishStats is separate from NewSnake because duplicate registration panics.
// Each Snake needs a unique prefix because the Exporter label is already the tablet name.
func PublishStats[T any](exporter statsExporter, prefix string, s *Snake[T]) {
	exporter.NewCounterFunc(prefix+"ShedCount", "Cumulative requests shed by the Snake load shedder", func() int64 {
		return s.ShedCount()
	})
	exporter.NewCounterFunc(prefix+"MemoryPressureDropCount", "Cumulative queued waiters dropped by Snake due to memory pressure", func() int64 {
		return s.memoryPressureDropCount.Load()
	})
	exporter.NewCounterFunc(prefix+"MemoryPressureRejectCount", "Cumulative incoming waiters rejected by Snake under memory pressure because no eligible queued waiter could be dropped", func() int64 {
		return s.memoryPressureRejectCount.Load()
	})
	exporter.NewCountersFuncWithMultiLabels(prefix+"MemoryPressureDropByPriority", "Cumulative queued waiters dropped due to memory pressure, labeled by victim priority", []string{"priority"}, s.memoryPressureDropByPriority.counts)
	exporter.NewCountersFuncWithMultiLabels(prefix+"MemoryPressureRejectByPriority", "Cumulative incoming waiters rejected due to memory pressure, labeled by arrival priority", []string{"priority"}, s.memoryPressureRejectByPriority.counts)
	exporter.NewCountersFuncWithMultiLabels(prefix+"ShedByPriority", "Cumulative requests shed by Snake, labeled by query priority (1 most important through 100 least)", []string{"priority"}, s.shedByPriority.counts)
	exporter.NewCountersFuncWithMultiLabels(prefix+"QueuedByPriority", "Cumulative requests newly queued in Snake, labeled by query priority (0 undroppable, 1 most important through 100 least); excludes immediate acquisitions and waiters migrated from the legacy queue", []string{"priority"}, s.queuedByPriority.counts)
	exporter.NewCounterFunc(prefix+"DroppingNanosTotal", "Cumulative nanoseconds CoDel spent in the dropping state, including time when the queue floor prevented shedding. ShedCount measures actual drops.", func() int64 {
		return s.DroppingNanos()
	})
	exporter.NewCounterFunc(prefix+"InitialTargetShadow20xCensoredCount", "Cumulative fixed-20x initial-target shadow bursts censored because shadow mode ended or memory-pressure admission changed the workload before an outcome was known", func() int64 {
		return s.initialTargetShadowCensored.Load()
	})
	s.sojourn = exporter.NewHistogram(prefix+"SojournNs", "Distribution of Snake queue wait before dequeue, in nanoseconds", loadshedBucketCutoffs)
	s.queueLen = exporter.NewHistogram(prefix+"QueueLenObserved", "Distribution of Snake CoDel queue length, sampled at each change", lengthBucketCutoffs)
	s.droppableLen = exporter.NewHistogram(prefix+"DroppableLenObserved", "Distribution of Snake CoDel droppable queue length, sampled at each change", lengthBucketCutoffs)
	s.interval = exporter.NewHistogram(prefix+"IntervalObservedNs", "Distribution of Snake CoDel control interval in nanoseconds, sampled at each timer fire", intervalBucketCutoffs)
	s.dropCount = exporter.NewHistogram(prefix+"DropCountObserved", "Distribution of Snake CoDel drop count (control-law state), sampled at each timer fire", lengthBucketCutoffs)
	s.timerLag = exporter.NewHistogram(prefix+"DropTimerLagNs", "Distribution of how late the Snake CoDel drop timer fired versus its scheduled time, in nanoseconds; high values mean shedding decisions are delayed under CPU contention", loadshedBucketCutoffs)

	// InitialTargetShadow20xMs is populated only in shadow mode. A burst starts
	// when the waiting droppable backlog transitions
	// from 0 to 1 and ends only after it drains. This is independent of the live
	// CoDel target, interval, and count: every fresh burst is modeled as starting
	// fully relaxed.
	//
	// Each candidate target is evaluated over a fixed interval of target * 20.
	// A candidate hits if, strictly before that interval ends, a granted request
	// has sojourn < target or the droppable backlog drains. The histogram records
	// the smallest candidate that hit; +Inf means all candidates missed. The
	// candidates are 5, 10, 20, 40, 80, 160, 320, and 640ms, with corresponding
	// intervals of 100, 200, 400, 800, 1600, 3200, 6400, and 12800ms.
	//
	// Prometheus exports stats.Histogram buckets cumulatively. For the OLTP-read
	// pool, these queries backtest the 20ms target over one hour. Replace
	// "20" with another candidate in milliseconds, or snake_oltp_read with
	// snake_dml:
	//
	//   completed = sum(increase(vttablet_snake_oltp_read_initial_target_shadow20x_ms_count[1h]))
	//   hits      = sum(increase(vttablet_snake_oltp_read_initial_target_shadow20x_ms_bucket{le="20"}[1h]))
	//   misses    = completed - hits
	//   hit_ratio = hits / clamp_min(completed, 1)
	//   censored  = sum(increase(vttablet_snake_oltp_read_initial_target_shadow20x_censored_count[1h]))
	//
	// Censored bursts are excluded from completed. A valid no-drop shadow run
	// has censored == 0. This histogram encodes binary candidate
	// outcomes, not sampled latency: do not use _sum or histogram_quantile().
	s.initialTargetShadowRequired = exporter.NewHistogram(prefix+"InitialTargetShadow20xMs", "Smallest candidate initial target that hit during a completed no-drop shadow burst using fixed target*20 intervals, in milliseconds; +Inf means every candidate missed", initialTargetShadowMetricCutoffsMs)
}
