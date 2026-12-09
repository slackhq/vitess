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
	"slices"
	"time"

	"vitess.io/vitess/go/stats"
)

// statsExporter prevents a servenv dependency while letting tests capture metric registrations.
type statsExporter interface {
	NewCounterFunc(name, help string, f func() int64) *stats.CounterFunc
	NewHistogram(name, help string, cutoffs []int64) *stats.Histogram
	NewCountersWithMultiLabels(name, help string, labels []string) *stats.CountersWithMultiLabels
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

// longWaitBucketCutoffs extends loadshedBucketCutoffs to 60s for pools whose
// connections are held for seconds, where waits and CoDel intervals routinely
// exceed the 500ms top cutoff.
var longWaitBucketCutoffs = append(slices.Clone(loadshedBucketCutoffs), durationNanos(
	time.Second,
	2*time.Second,
	5*time.Second,
	10*time.Second,
	20*time.Second,
	30*time.Second,
	60*time.Second,
)...)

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
	publishStats(exporter, prefix, s, loadshedBucketCutoffs, intervalBucketCutoffs)
}

// PublishLongWaitStats is PublishStats for a pool whose connections are held
// for seconds, such as the stream pool. Its sojourn and interval histograms
// extend to 60s so that waits around a target of a second or more still land
// in finite buckets.
func PublishLongWaitStats[T any](exporter statsExporter, prefix string, s *Snake[T]) {
	publishStats(exporter, prefix, s, longWaitBucketCutoffs, longWaitBucketCutoffs)
}

func publishStats[T any](exporter statsExporter, prefix string, s *Snake[T], sojournCutoffs, intervalCutoffs []int64) {
	exporter.NewCounterFunc(prefix+"ShedCount", "Cumulative requests shed by the Snake load shedder", func() int64 {
		return s.ShedCount()
	})
	s.shedByPriority = exporter.NewCountersWithMultiLabels(prefix+"ShedByPriority", "Cumulative requests shed by the Snake load shedder, labeled by query priority (\"0\" undroppable, \"1\" most important .. \"100\" least); sum equals ShedCount", []string{"priority"})
	s.acquireByPriority = exporter.NewCountersWithMultiLabels(prefix+"AcquireByPriority", "Cumulative Acquire attempts (offered load) labeled by query priority (\"0\" undroppable, \"1\" most important .. \"100\" least); ShedByPriority/AcquireByPriority is the per-priority shed rate", []string{"priority"})
	exporter.NewCounterFunc(prefix+"DroppingNanosTotal", "Cumulative nanoseconds Snake CoDel spent in the dropping state; rate() yields the fraction of time shedding", func() int64 {
		return s.DroppingNanos()
	})
	exporter.NewCounterFunc(prefix+"InitialTargetShadow20xCensoredCount", "Cumulative fixed-20x initial-target shadow bursts censored because shadow mode ended before an outcome was known", func() int64 {
		return s.initialTargetShadowCensored.Load()
	})
	s.sojourn = exporter.NewHistogram(prefix+"SojournNs", "Distribution of Snake queue wait before dequeue, in nanoseconds", sojournCutoffs)
	s.queueLen = exporter.NewHistogram(prefix+"QueueLenObserved", "Distribution of Snake CoDel queue length, sampled at each change", lengthBucketCutoffs)
	s.droppableLen = exporter.NewHistogram(prefix+"DroppableLenObserved", "Distribution of Snake CoDel droppable queue length, sampled at each change", lengthBucketCutoffs)
	s.interval = exporter.NewHistogram(prefix+"IntervalObservedNs", "Distribution of Snake CoDel control interval in nanoseconds, sampled at each timer fire", intervalCutoffs)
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
