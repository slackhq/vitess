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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnakeDefaultModeIsOff(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = nil
	snake := NewSnake[string](cfg)

	_, dropped := snake.Enqueue("queued", 1)

	assert.Empty(t, dropped)
	assert.Equal(t, ModeOff, snake.mode())
	assert.Zero(t, snake.q.dropNextNs)
}

func TestSnakeCancelMatching(t *testing.T) {
	snake := NewSnake[string](SnakeConfig{})
	snake.Enqueue("first", 1)
	snake.Enqueue("second", 1)

	removed := snake.CancelMatching(func(value string) bool {
		return value == "second"
	})

	require.True(t, removed)
	assert.Equal(t, 1, snake.Len())
}

func TestSnakeDrain(t *testing.T) {
	snake := NewSnake[string](defaultSnakeConfig())
	snake.EnqueueExisting("first", PriorityUndroppable)
	snake.EnqueueExisting("second", PriorityUndroppable)

	assert.Equal(t, []string{"first", "second"}, snake.Drain())
	assert.Zero(t, snake.Len())
}

func TestSnakeEnqueueExistingDoesNotCountAcquire(t *testing.T) {
	snake := NewSnake[string](SnakeConfig{})
	exporter := newFakeExporter()
	PublishStats(exporter, "SnakeTest", snake)

	snake.Enqueue("new", 1)
	snake.EnqueueExisting("existing", PriorityUndroppable)

	require.Contains(t, exporter.multiCounters, "SnakeTestAcquireByPriority")
	assert.Equal(t, map[string]int64{"1": 1}, exporter.multiCounters["SnakeTestAcquireByPriority"].Counts())
}

func TestSnakeMemoryPressurePrefersOlderMigratedWaiterAtSamePriority(t *testing.T) {
	snake := NewSnake[string](defaultSnakeConfig())
	snake.EnqueueExisting("migrated zero", PriorityUndroppable)
	snake.EnqueueExisting("migrated low", 70)
	regular, _ := snake.Enqueue("new low", 70)

	require.Same(t, regular, snake.q.droppable.max(), "CoDel must not select migrated waiters")
	require.Equal(t, 1, snake.q.droppableLen)
	victim, ok := snake.DropForMemoryPressure(70)
	require.True(t, ok)
	assert.Equal(t, "migrated low", victim)
	snake.Enqueue("replacement", 70)

	victim, ok = snake.DropForMemoryPressure(70)
	require.True(t, ok)
	assert.Equal(t, "new low", victim)
	snake.Enqueue("second replacement", 70)
}

func TestSnakeStaleShadowTimerCannotConsumeLaterArm(t *testing.T) {
	cfg := defaultSnakeConfig()
	cfg.Mode = func() Mode { return ModeShadow }
	s := NewSnake[string](cfg)
	var now int64
	s.clockFunc = func() int64 { return now }
	s.q.nowNs = s.clockFunc

	first, _ := s.Enqueue("first burst", 1)
	require.True(t, s.shadowTimerArmed)
	firstGeneration := s.shadowTimerGeneration
	now++
	_, evicted := s.DropForMemoryPressure(2)
	require.False(t, evicted)
	require.False(t, s.shadowTimerArmed)
	require.True(t, s.Cancel(first))
	s.Enqueue("second burst", 1)
	require.True(t, s.shadowTimerArmed)
	secondGeneration := s.shadowTimerGeneration

	now = initialTargetShadowMaxIntervalNs
	s.LockedShadowTimerFired(firstGeneration)
	require.True(t, s.shadowTimerArmed, "obsolete callback must leave the later timer armed")
	assert.True(t, s.initialTargetShadow.active)
	assert.Zero(t, s.initialTargetShadowRequired.Count())

	now++
	s.LockedShadowTimerFired(secondGeneration)
	assert.False(t, s.shadowTimerArmed)
	assert.False(t, s.initialTargetShadow.active)
	assert.EqualValues(t, 1, s.initialTargetShadowRequired.Counts()["inf"])
}

func TestSnakeShedByPriorityMetric(t *testing.T) {
	snake := NewSnake[string](SnakeConfig{})
	exporter := newFakeExporter()
	PublishStats(exporter, "SnakeTest", snake)

	snake.droppedValues([]*Request[string]{
		newRequest("highest", 1),
		newRequest("middle", 50),
		newRequest("lowest", 100),
	})

	require.Contains(t, exporter.multiCounters, "SnakeTestShedByPriority")
	assert.Equal(t, map[string]int64{
		"1":   1,
		"50":  1,
		"100": 1,
	}, exporter.multiCounters["SnakeTestShedByPriority"].Counts())
}
