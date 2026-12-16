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
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeProc is a /proc tree with the files runnableBaseline reads.
type fakeProc struct {
	t   *testing.T
	dir string
}

func newFakeProc(t *testing.T) fakeProc {
	return fakeProc{t: t, dir: t.TempDir()}
}

func (p fakeProc) write(path, content string) {
	p.t.Helper()
	full := filepath.Join(p.dir, path)
	require.NoError(p.t, os.MkdirAll(filepath.Dir(full), 0o700))
	require.NoError(p.t, os.WriteFile(full, []byte(content), 0o600))
}

// host writes a version 15 /proc/schedstat with each CPU's running and
// waiting ns.
func (p fakeProc) host(cpus ...[2]int64) {
	p.hostVersion(15, cpus...)
}

func (p fakeProc) hostVersion(version int, cpus ...[2]int64) {
	content := fmt.Sprintf("version %d\ntimestamp 4295\n", version)
	for i, c := range cpus {
		content += fmt.Sprintf("cpu%d 0 0 100 50 80 40 %d %d 300\n", i, c[0], c[1])
		content += fmt.Sprintf("domain0 %d 1 2 3 4 5 6 7 8 9 10 11 12\n", i)
	}
	p.write("schedstat", content)
}

func (p fakeProc) process(pid int, comm string) {
	p.write(filepath.Join(strconv.Itoa(pid), "comm"), comm+"\n")
	require.NoError(p.t, os.MkdirAll(filepath.Join(p.dir, strconv.Itoa(pid), "task"), 0o700))
}

func (p fakeProc) thread(pid, tid int, running, waiting int64) {
	p.write(filepath.Join(strconv.Itoa(pid), "task", strconv.Itoa(tid), "schedstat"), fmt.Sprintf("%d %d 42\n", running, waiting))
}

func (p fakeProc) exit(pid int) {
	require.NoError(p.t, os.RemoveAll(filepath.Join(p.dir, strconv.Itoa(pid))))
}

func TestRunnableBaseline(t *testing.T) {
	sec := int64(time.Second)
	start := time.Now()
	at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }
	rescan := int(mysqldRescanEvery / time.Second)

	// primed returns a baseline over a fake /proc with mysqld as pid 100,
	// with one thread, 100, sampled once at at(0).
	primed := func(t *testing.T) (fakeProc, *runnableBaseline) {
		p := newFakeProc(t)
		p.process(100, "mysqld")
		p.thread(100, 100, 0, 0)
		p.host([2]int64{0, 0})
		b := newRunnableBaseline(p.dir)
		b.sample(at(0))
		require.Zero(t, b.load(), "the first sample only primes")
		return p, b
	}

	t.Run("host time outside mysqld per second", func(t *testing.T) {
		p := newFakeProc(t)
		p.process(100, "mysqld")
		p.process(200, "vttablet")
		p.thread(100, 100, 0, 0)
		p.thread(100, 101, 0, 0)
		p.thread(200, 200, 0, 0)
		p.host([2]int64{0, 0}, [2]int64{0, 0})
		b := newRunnableBaseline(p.dir)

		b.sample(at(0))
		assert.Zero(t, b.load(), "the first sample only primes")

		// Over 1 s the host's tasks ran and waited for 10 s across two CPUs;
		// mysqld's two threads account for 4 s of it.
		p.host([2]int64{3 * sec, 2 * sec}, [2]int64{4 * sec, 1 * sec})
		p.thread(100, 100, 2*sec, sec)
		p.thread(100, 101, sec/2, sec/2)
		p.thread(200, 200, 6*sec, 0)
		b.sample(at(1))
		assert.EqualValues(t, 6, b.load())
		assert.EqualValues(t, 14, b.subtract(20))
		assert.Zero(t, b.subtract(5), "the count never goes below 0")

		// Over the next 2 s: 8 s on the host, 3 s of it mysqld's: 2.5 → 3.
		p.host([2]int64{5 * sec, 4 * sec}, [2]int64{7 * sec, 2 * sec})
		p.thread(100, 100, 4*sec, 2*sec)
		b.sample(at(3))
		assert.EqualValues(t, 3, b.load())
	})

	t.Run("a new thread in a tracked mysqld counts in full", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 101, 2*sec, 0)
		p.thread(100, 100, sec, 0)
		p.host([2]int64{4 * sec, 0})
		b.sample(at(1))
		assert.EqualValues(t, 1, b.load())
	})

	t.Run("mysqld threads that exit drop out", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 101, 0, 0)
		p.host([2]int64{sec, 0})
		b.sample(at(1))

		require.NoError(t, os.RemoveAll(filepath.Join(p.dir, "100", "task", "101")))
		p.thread(100, 100, sec, 0)
		p.host([2]int64{4 * sec, 0})
		b.sample(at(2))
		assert.EqualValues(t, 2, b.load())
	})

	t.Run("a thread whose time goes back adds nothing", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 100, 5*sec, 0)
		p.host([2]int64{5 * sec, 0})
		b.sample(at(1))
		require.Zero(t, b.load())

		p.thread(100, 100, sec, 0)
		p.host([2]int64{8 * sec, 0})
		b.sample(at(2))
		assert.EqualValues(t, 3, b.load())
	})

	t.Run("no mysqld subtracts nothing until a rescan finds one", func(t *testing.T) {
		p := newFakeProc(t)
		p.process(200, "vttablet")
		p.host([2]int64{0, 0})
		b := newRunnableBaseline(p.dir)
		b.sample(at(0))
		p.host([2]int64{5 * sec, 0})
		b.sample(at(1))
		assert.Zero(t, b.load())
		assert.EqualValues(t, 9, b.subtract(9))

		p.process(100, "mysqld")
		p.thread(100, 100, 50*sec, 0)
		p.host([2]int64{9 * sec, 0})
		b.sample(at(2))
		assert.Empty(t, b.pids, "no rescan before mysqldRescanEvery passes")

		p.host([2]int64{20 * sec, 0})
		b.sample(at(rescan))
		assert.Equal(t, []int{100}, b.pids)
		assert.Zero(t, b.load(), "a mysqld just found has no earlier reading of its threads")

		p.thread(100, 100, 51*sec, 0)
		p.host([2]int64{24 * sec, 0})
		b.sample(at(rescan + 1))
		assert.EqualValues(t, 3, b.load())
	})

	t.Run("a restarted mysqld is found on the next sample", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 100, sec, 0)
		p.host([2]int64{3 * sec, 0})
		b.sample(at(1))
		require.EqualValues(t, 2, b.load())

		p.exit(100)
		p.host([2]int64{5 * sec, 0})
		b.sample(at(2))
		assert.Zero(t, b.load(), "mysqld is gone")
		assert.Empty(t, b.pids)

		p.process(300, "mysqld")
		p.thread(300, 300, 50*sec, 0)
		p.host([2]int64{6 * sec, 0})
		b.sample(at(3))
		assert.Equal(t, []int{300}, b.pids)
		assert.Zero(t, b.load())

		p.thread(300, 300, 51*sec, 0)
		p.host([2]int64{9 * sec, 0})
		b.sample(at(4))
		assert.EqualValues(t, 2, b.load())
	})

	t.Run("a pid reused by another command is dropped", func(t *testing.T) {
		p, b := primed(t)
		p.process(100, "bash")
		p.thread(100, 100, sec, 0)
		p.host([2]int64{3 * sec, 0})
		b.sample(at(1))
		assert.Zero(t, b.load())
		assert.Empty(t, b.pids)
	})

	t.Run("a second mysqld is found on the periodic rescan", func(t *testing.T) {
		p, b := primed(t)
		p.process(101, "mysqld")
		p.thread(101, 500, 50*sec, 0)
		p.thread(100, 100, sec, 0)
		p.host([2]int64{3 * sec, 0})
		b.sample(at(rescan))
		assert.Equal(t, []int{100, 101}, b.pids)
		assert.Zero(t, b.load(), "the new mysqld's threads have no earlier reading")

		p.thread(100, 100, 2*sec, 0)
		p.thread(101, 500, 51*sec, 0)
		p.host([2]int64{8 * sec, 0})
		b.sample(at(rescan + 1))
		assert.EqualValues(t, 3, b.load())
	})

	t.Run("one of two mysqlds exiting leaves that sample unmeasured", func(t *testing.T) {
		p, b := primed(t)
		p.process(101, "mysqld")
		p.thread(101, 500, 0, 0)
		b.sample(at(rescan))
		p.thread(100, 100, sec, 0)
		p.thread(101, 500, sec, 0)
		p.host([2]int64{5 * sec, 0})
		b.sample(at(rescan + 1))
		require.EqualValues(t, 3, b.load())

		p.exit(101)
		p.thread(100, 100, 2*sec, 0)
		p.host([2]int64{9 * sec, 0})
		b.sample(at(rescan + 2))
		assert.Zero(t, b.load())
		assert.Equal(t, []int{100}, b.pids)

		p.thread(100, 100, 3*sec, 0)
		p.host([2]int64{12 * sec, 0})
		b.sample(at(rescan + 3))
		assert.EqualValues(t, 2, b.load())
	})

	t.Run("more mysqld time than host time clamps to 0", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 100, 3*sec, 0)
		p.host([2]int64{sec, 0})
		b.sample(at(1))
		assert.Zero(t, b.load())
	})

	t.Run("only CPUs in both samples count", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 100, sec, 0)
		p.host([2]int64{3 * sec, 0}, [2]int64{100 * sec, 0})
		b.sample(at(1))
		assert.EqualValues(t, 2, b.load(), "a CPU that came online adds nothing yet")

		p.thread(100, 100, 2*sec, 0)
		p.host([2]int64{sec, 0}, [2]int64{104 * sec, 0})
		b.sample(at(2))
		assert.EqualValues(t, 3, b.load(), "a CPU whose time went back adds nothing")

		p.thread(100, 100, 3*sec, 0)
		p.host([2]int64{3 * sec, 0})
		b.sample(at(3))
		assert.EqualValues(t, 1, b.load(), "a CPU that went offline adds nothing")
	})

	t.Run("unreadable or unknown schedstat stores 0 and starts fresh", func(t *testing.T) {
		p, b := primed(t)
		p.thread(100, 100, sec, 0)
		p.host([2]int64{5 * sec, 0})
		b.sample(at(1))
		require.EqualValues(t, 4, b.load())

		p.write("schedstat", "version 15\ncpu0 1 2 3\n")
		b.sample(at(2))
		assert.Zero(t, b.load(), "malformed cpu line")

		p.host([2]int64{10 * sec, 0})
		p.thread(100, 100, 50*sec, 0)
		b.sample(at(3))
		assert.Zero(t, b.load(), "the first sample after a failed read only primes")

		p.host([2]int64{12 * sec, 0})
		p.thread(100, 100, 51*sec, 0)
		b.sample(at(4))
		assert.EqualValues(t, 1, b.load(), "measured again over the last second")

		p.hostVersion(18, [2]int64{14 * sec, 0})
		b.sample(at(5))
		assert.Zero(t, b.load(), "unknown schedstat version")

		require.NoError(t, os.Remove(filepath.Join(p.dir, "schedstat")))
		b.sample(at(6))
		assert.Zero(t, b.load(), "no schedstat")
	})

	t.Run("host", func(t *testing.T) {
		if _, err := os.Stat("/proc/schedstat"); err != nil {
			t.Skip("no /proc/schedstat")
		}
		b := newRunnableBaseline("/proc")
		total := func() (int64, bool) {
			cpus, ok := b.readHost()
			var sum int64
			for _, ns := range cpus {
				sum += ns
			}
			return sum, ok
		}
		first, ok := total()
		if !ok {
			t.Skip("unsupported /proc/schedstat")
		}
		assert.Eventually(t, func() bool {
			for range 1_000_000 {
				_ = time.Now()
			}
			now, ok := total()
			return ok && now > first
		}, 5*time.Second, time.Millisecond, "running this test adds to the host's time")
	})
}
