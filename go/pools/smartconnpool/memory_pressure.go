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
	"math"
	"runtime/metrics"
	"sync/atomic"
	"time"
)

const (
	memoryPressureSampleInterval = 100 * time.Millisecond
	memoryPressureSampling       = -1
)

type memoryPressureCache struct {
	nextSampleAt atomic.Int64
	pressure     atomic.Bool
}

var (
	processMemoryPressure    memoryPressureCache
	memoryPressureClockStart = time.Now()
)

func underMemoryPressure() bool {
	return processMemoryPressure.load(time.Since(memoryPressureClockStart), sampleMemoryPressure)
}

func (c *memoryPressureCache) load(now time.Duration, sample func() bool) bool {
	next := c.nextSampleAt.Load()
	if next == memoryPressureSampling || int64(now) < next || !c.nextSampleAt.CompareAndSwap(next, memoryPressureSampling) {
		return c.pressure.Load()
	}

	pressure := sample()
	c.pressure.Store(pressure)
	c.nextSampleAt.Store(int64(now + memoryPressureSampleInterval))
	return pressure
}

func sampleMemoryPressure() bool {
	samples := [...]metrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(samples[:])
	return memoryPressureFromSample(samples[0].Value.Uint64(), samples[1].Value.Uint64(), samples[2].Value.Uint64())
}

func memoryPressureFromSample(total, released, limit uint64) bool {
	if limit == 0 || limit >= math.MaxInt64 || released > total {
		return false
	}

	return total-released >= limit-limit/10
}
