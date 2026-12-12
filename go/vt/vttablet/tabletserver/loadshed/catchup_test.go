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
)

// catchUpCoDelConfig matches the tablet defaults: a 5ms target, an interval
// ratio of 20 (100ms interval) and a 100ms minimum drop delay.
func catchUpCoDelConfig() CoDelConfig {
	const (
		target       = 5 * time.Millisecond
		interval     = 20 * target
		minDropDelay = 100 * time.Millisecond
	)
	return CoDelConfig{
		IntervalNs:        func() int64 { return interval.Nanoseconds() },
		InitialIntervalNs: func() int64 { return interval.Nanoseconds() },
		TargetNs:          func() int64 { return target.Nanoseconds() },
		InitialTargetNs:   func() int64 { return target.Nanoseconds() },
		Exponent:          func() float64 { return 1 },
		MinDropDelayNs:    func() int64 { return minDropDelay.Nanoseconds() },
	}
}

// countingCoDelConfig wraps catchUpCoDelConfig and counts interval lookups,
// one per control-law step.
func countingCoDelConfig(steps *int) CoDelConfig {
	cfg := catchUpCoDelConfig()
	interval, initialInterval := cfg.IntervalNs, cfg.InitialIntervalNs
	cfg.IntervalNs = func() int64 { *steps++; return interval() }
	cfg.InitialIntervalNs = func() int64 { *steps++; return initialInterval() }
	return cfg
}

// A stale drop deadline left at count 1 must not make the first droppable
// enqueue after a long idle period replay every elapsed interval.
func TestCoDelEnqueueAfterLongIdleIsConstantWork(t *testing.T) {
	ms := int64(time.Millisecond)
	const idle = 24 * time.Hour

	t.Run("after micro-bursts", func(t *testing.T) {
		var steps int
		clock := newTestClock()
		q, _ := newTestQueue(countingCoDelConfig(&steps), clock)

		r0 := testEnqueue(q, true)
		clock.now = 40 * ms
		q.lockedDequeue(r0)
		clock.now = 60 * ms
		r1 := testEnqueue(q, true) // re-seeds dropNextNs to 160ms
		clock.now = 70 * ms
		q.lockedDequeue(r1)
		clock.now = 100 * ms
		q.lockedRunTimer(func() bool { return false }) // early fire, droppable queue empty
		require.Equal(t, 160*ms, q.dropNextNs, "setup: the early fire leaves the re-seeded deadline")
		require.Equal(t, 1, q.count)

		clock.advance(idle.Nanoseconds())
		steps = 0
		testEnqueue(q, true)
		assert.LessOrEqual(t, steps, 4, "first enqueue after %v idle", idle)
		assert.Equal(t, clock.now+100*ms, q.dropNextNs)
	})

	t.Run("stale deadline at count 1", func(t *testing.T) {
		var steps int
		clock := newTestClock()
		q, _ := newTestQueue(countingCoDelConfig(&steps), clock)
		q.dropNextNs = 160 * ms
		clock.advance(idle.Nanoseconds())
		steps = 0
		testEnqueue(q, true)
		assert.LessOrEqual(t, steps, 4, "first enqueue after %v idle", idle)
		assert.Equal(t, 1, q.count)
		assert.Equal(t, clock.now+100*ms, q.dropNextNs)
	})

	t.Run("easing never ran", func(t *testing.T) {
		// count > 1 with no timer fires at all (for example a starved timer
		// goroutine). Catching up is bounded by count, not by the idle time.
		var steps int
		clock := newTestClock()
		q, _ := newTestQueue(countingCoDelConfig(&steps), clock)
		const count = 50
		q.count = count
		q.dropNextNs = 160 * ms
		clock.advance(idle.Nanoseconds())
		steps = 0
		testEnqueue(q, true)
		assert.LessOrEqual(t, steps, count+4, "first enqueue after %v idle", idle)
		assert.Equal(t, 1, q.count, "a long idle period fully relaxes the controller")
		assert.Equal(t, clock.now+100*ms, q.dropNextNs)
	})
}
