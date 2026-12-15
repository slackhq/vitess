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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMemoryPressureFromSample(t *testing.T) {
	assert.False(t, memoryPressureFromSample(109, 20, 100))
	assert.True(t, memoryPressureFromSample(110, 20, 100))
	assert.False(t, memoryPressureFromSample(90, 0, 101))
	assert.True(t, memoryPressureFromSample(91, 0, 101))
	assert.True(t, memoryPressureFromSample(8_301_034_833_169_298_226, 0, math.MaxInt64-1))
	assert.False(t, memoryPressureFromSample(math.MaxInt64, 0, math.MaxInt64))
	assert.False(t, memoryPressureFromSample(100, 0, 0))
}

func TestMemoryPressureCache(t *testing.T) {
	var cache memoryPressureCache
	assert.True(t, cache.load(0, func() bool { return true }))
	unexpectedSample := func() bool {
		assert.Fail(t, "unexpected sample")
		return false
	}
	assert.True(t, cache.load(100*time.Millisecond-time.Nanosecond, unexpectedSample))
	assert.False(t, cache.load(100*time.Millisecond, func() bool {
		assert.True(t, cache.load(250*time.Millisecond, unexpectedSample))
		return false
	}))
}
