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
	"bytes"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// baselineEvery is how often the runnable threads outside mysqld are
	// estimated again.
	baselineEvery = time.Second
	// mysqldRescanEvery is how often /proc is scanned for mysqld processes.
	mysqldRescanEvery = 10 * time.Second
)

var (
	procBaseline      = newRunnableBaseline("/proc")
	startProcBaseline sync.Once
)

// mysqldRunnable returns the host's runnable thread count from /proc/loadavg
// minus the host's mean runnable threads outside mysqld over the last
// baselineEvery, or false when /proc/loadavg can't be read. Until that mean
// has been measured, and while it can't be, nothing is subtracted.
func mysqldRunnable() (int64, bool) {
	startRunnableBaseline()
	n, ok := procLoadavg.runnable()
	if !ok {
		return 0, false
	}
	return procBaseline.subtract(n), true
}

// startRunnableBaseline starts the goroutine that keeps procBaseline current,
// once per process.
func startRunnableBaseline() {
	startProcBaseline.Do(func() {
		go procBaseline.run(baselineEvery)
	})
}

// runnableBaseline estimates the host's mean runnable threads outside mysqld:
// the time tasks spent running or waiting to run on every CPU, from
// /proc/schedstat, minus the same for mysqld's threads, from their schedstat
// files, over the time between two samples. The host's running time grows
// when a task is switched out, a thread's at every tick, so a mysqld thread
// that runs without a switch for longer than a sample reads low in one sample
// and high in the next. Under the load the backstop guards against, threads
// switch every few milliseconds.
type runnableBaseline struct {
	proc string
	// value is the estimate rounded to whole threads.
	value atomic.Int64

	// The rest is used only by sample.
	lastAt time.Time
	// cpus is each CPU's running and waiting time, in ns, by its cpu line's
	// name, at the last sample; nil when there is no earlier reading.
	cpus map[string]int64
	// threads is each mysqld thread's running and waiting time, in ns, by
	// thread ID, at the last sample.
	threads map[int]int64
	pids    []int
	scanAt  time.Time
}

func newRunnableBaseline(proc string) *runnableBaseline {
	return &runnableBaseline{proc: proc}
}

func (b *runnableBaseline) load() int64 {
	return b.value.Load()
}

// subtract returns a host runnable thread count less the baseline, at least 0.
func (b *runnableBaseline) subtract(n int64) int64 {
	return max(n-b.load(), 0)
}

func (b *runnableBaseline) run(every time.Duration) {
	b.sample(time.Now())
	ticker := time.NewTicker(every)
	for range ticker.C {
		b.sample(time.Now())
	}
}

// sample estimates the baseline over the time since the last sample. It
// stores 0 when /proc/schedstat can't be read, no mysqld process is found, or
// there is no earlier reading of the host or of a mysqld process to compare
// with.
func (b *runnableBaseline) sample(now time.Time) {
	cpus, ok := b.readHost()
	if !ok {
		// Forget mysqld too, so the next readings of both start fresh.
		b.cpus, b.threads, b.pids, b.scanAt = nil, nil, nil, time.Time{}
		b.value.Store(0)
		return
	}
	var hostAdded int64
	for name, ns := range cpus {
		if prev, ok := b.cpus[name]; ok && ns >= prev {
			hostAdded += ns - prev
		}
	}
	primed, dt := b.cpus != nil, now.Sub(b.lastAt)
	b.cpus, b.lastAt = cpus, now
	mysqldAdded, measured := b.readMysqld(now)
	if !primed || !measured || dt <= 0 {
		b.value.Store(0)
		return
	}
	outside := float64(hostAdded-mysqldAdded) / float64(dt)
	b.value.Store(max(int64(math.Round(outside)), 0))
}

// readHost returns each CPU's time spent by tasks running and waiting to run,
// fields 7 and 8 of its line in /proc/schedstat, for schedstat versions 15
// through 17.
func (b *runnableBaseline) readHost() (map[string]int64, bool) {
	data, err := os.ReadFile(filepath.Join(b.proc, "schedstat"))
	if err != nil {
		return nil, false
	}
	lines := bytes.Split(data, []byte{'\n'})
	version, ok := bytes.CutPrefix(lines[0], []byte("version "))
	if !ok {
		return nil, false
	}
	if v, err := strconv.Atoi(string(version)); err != nil || v < 15 || v > 17 {
		return nil, false
	}
	cpus := make(map[string]int64, len(b.cpus))
	for _, line := range lines[1:] {
		if !bytes.HasPrefix(line, []byte("cpu")) {
			continue
		}
		fields := bytes.Fields(line)
		if len(fields) < 9 {
			return nil, false
		}
		running, err1 := strconv.ParseInt(string(fields[7]), 10, 64)
		waiting, err2 := strconv.ParseInt(string(fields[8]), 10, 64)
		if err1 != nil || err2 != nil {
			return nil, false
		}
		cpus[string(fields[0])] = running + waiting
	}
	return cpus, len(cpus) > 0
}

// readMysqld returns how much running and waiting time mysqld's threads added
// since the last sample, and whether that was measured: false when no mysqld
// process was found, when one was found since the last sample, so its threads
// have no earlier reading, or when one exited. A thread first seen in a
// process that was already tracked started since the last sample, so all its
// time counts.
// Threads that exited since the last sample are missed, so their time is
// counted as outside mysqld.
func (b *runnableBaseline) readMysqld(now time.Time) (int64, bool) {
	last := b.pids
	if !now.Before(b.scanAt) {
		b.pids = b.findMysqld()
		b.scanAt = now.Add(mysqldRescanEvery)
	}
	threads := make(map[int]int64, len(b.threads))
	var added int64
	measured := len(b.pids) > 0
	alive := make([]int, 0, len(b.pids))
	for _, pid := range b.pids {
		dir := filepath.Join(b.proc, strconv.Itoa(pid))
		if comm, err := os.ReadFile(filepath.Join(dir, "comm")); err != nil || string(bytes.TrimSpace(comm)) != "mysqld" {
			continue
		}
		tasks, err := os.ReadDir(filepath.Join(dir, "task"))
		if err != nil {
			continue
		}
		alive = append(alive, pid)
		tracked := slices.Contains(last, pid)
		measured = measured && tracked
		for _, task := range tasks {
			tid, err := strconv.Atoi(task.Name())
			if err != nil {
				continue
			}
			ns, ok := readTaskSchedstat(filepath.Join(dir, "task", task.Name(), "schedstat"))
			if !ok {
				continue
			}
			threads[tid] = ns
			if prev, ok := b.threads[tid]; ok {
				added += max(ns-prev, 0)
			} else if tracked {
				added += ns
			}
		}
	}
	if len(alive) < len(b.pids) {
		// A mysqld exited or its pid was reused: look for its successor on
		// the next sample.
		b.scanAt = now
	}
	for _, pid := range last {
		// A mysqld that exited since the last sample took that time with it.
		measured = measured && slices.Contains(alive, pid)
	}
	b.pids = alive
	b.threads = threads
	return added, measured && len(alive) > 0
}

// findMysqld returns the IDs of the processes in proc whose command is mysqld.
func (b *runnableBaseline) findMysqld() []int {
	entries, err := os.ReadDir(b.proc)
	if err != nil {
		return nil
	}
	var pids []int
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		comm, err := os.ReadFile(filepath.Join(b.proc, entry.Name(), "comm"))
		if err != nil {
			continue
		}
		if string(bytes.TrimSpace(comm)) == "mysqld" {
			pids = append(pids, pid)
		}
	}
	return pids
}

// readTaskSchedstat returns a thread's time running plus waiting to run, in
// ns, the first two fields of its schedstat file.
func readTaskSchedstat(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	fields := bytes.Fields(data)
	if len(fields) < 2 {
		return 0, false
	}
	running, err1 := strconv.ParseInt(string(fields[0]), 10, 64)
	waiting, err2 := strconv.ParseInt(string(fields[1]), 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return running + waiting, true
}
