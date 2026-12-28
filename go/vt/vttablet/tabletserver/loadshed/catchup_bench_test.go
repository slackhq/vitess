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
	"fmt"
	"sync"
	"testing"
	"time"
)

// productionShapedCoDelConfig mirrors tabletenv.LoadshedConfig.CoDelConfig:
// every interval lookup takes a read lock and recomputes target × ratio
// (defaults: 5ms × 20 = 100ms).
func productionShapedCoDelConfig() CoDelConfig {
	var mu sync.RWMutex
	target, ratio := 5*time.Millisecond, 20.0
	cfg := catchUpCoDelConfig()
	cfg.IntervalNs = func() int64 {
		mu.RLock()
		defer mu.RUnlock()
		return time.Duration(float64(target) * ratio).Nanoseconds()
	}
	cfg.InitialIntervalNs = cfg.IntervalNs
	return cfg
}

// BenchmarkCoDelFirstEnqueueAfterIdle times the first droppable enqueue after
// an idle period that began with an episode left at count 1 and a pending
// drop deadline (for example after an early timer fire with the droppable
// queue empty). In production the whole call runs under the waitlist mutex,
// so ns/op is how long that mutex is held.
func BenchmarkCoDelFirstEnqueueAfterIdle(b *testing.B) {
	for _, idle := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour, 7 * 24 * time.Hour} {
		b.Run(fmt.Sprintf("idle=%v", idle), func(b *testing.B) {
			cfg := productionShapedCoDelConfig()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				clock := newTestClock()
				q, _ := newTestQueue(cfg, clock)
				q.dropNextNs = 160 * int64(time.Millisecond)
				clock.advance(idle.Nanoseconds())
				b.StartTimer()
				testEnqueue(q, true)
			}
		})
	}
}
