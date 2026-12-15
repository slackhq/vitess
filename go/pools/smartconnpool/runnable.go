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
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// runnableCacheFor is how long a runnable thread count read from
	// /proc/loadavg is reused.
	runnableCacheFor = 100 * time.Microsecond
	// loadavgReopenAfter is how long after a failed open, or a read error
	// that closed the file, /proc/loadavg is opened again.
	loadavgReopenAfter = time.Second
)

var procLoadavg = newLoadavgReader("/proc/loadavg")

// hostRunnable returns the host's runnable thread count, or false when
// /proc/loadavg can't be read. The count is host-wide, not limited to this
// process's cgroup.
func hostRunnable() (int64, bool) {
	return procLoadavg.runnable()
}

// loadavgFile is the part of an open /proc/loadavg the reader uses.
type loadavgFile interface {
	io.ReaderAt
	io.Closer
}

// loadavgReader reads the runnable thread count, the numerator of the fourth
// field of a /proc/loadavg file, through a file it keeps open. When the file
// can't be opened or read, it tries opening it again at most once every
// reopenAfter.
type loadavgReader struct {
	path        string
	epoch       time.Time
	open        func(path string) (loadavgFile, error)
	reopenAfter time.Duration

	// readAt is when value was read, in ns since epoch plus 1; 0 means never.
	readAt atomic.Int64
	// value is the runnable thread count, or -1 when it can't be read.
	value atomic.Int64

	mu   sync.Mutex
	file loadavgFile
	// openAt is the earliest time, in readAt's units, the file may be opened.
	openAt int64
	buf    [128]byte
}

func newLoadavgReader(path string) *loadavgReader {
	return &loadavgReader{
		path:        path,
		epoch:       time.Now(),
		open:        openLoadavg,
		reopenAfter: loadavgReopenAfter,
	}
}

func openLoadavg(path string) (loadavgFile, error) {
	return os.Open(path)
}

func (r *loadavgReader) runnable() (int64, bool) {
	now := int64(time.Since(r.epoch)) + 1
	if v, ok := r.cached(now); ok {
		return v, v >= 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if v, ok := r.cached(now); ok {
		return v, v >= 0
	}
	v := r.read(now)
	r.value.Store(v)
	r.readAt.Store(now)
	return v, v >= 0
}

func (r *loadavgReader) cached(now int64) (int64, bool) {
	at := r.readAt.Load()
	if at == 0 || now-at >= int64(runnableCacheFor) {
		return 0, false
	}
	return r.value.Load(), true
}

// read reads the file again, opening it first when it isn't open and the
// reopen backoff has passed. A read error closes the file, so a later read
// opens it again. It runs under mu.
func (r *loadavgReader) read(now int64) int64 {
	if r.file == nil {
		if now < r.openAt {
			return -1
		}
		f, err := r.open(r.path)
		if err != nil {
			r.openAt = now + int64(r.reopenAfter)
			return -1
		}
		r.file = f
	}
	n, err := r.file.ReadAt(r.buf[:], 0)
	if n == 0 && err != nil {
		r.file.Close()
		r.file = nil
		r.openAt = now + int64(r.reopenAfter)
		return -1
	}
	v, ok := parseLoadavgRunnable(r.buf[:n])
	if !ok {
		return -1
	}
	return v
}

// parseLoadavgRunnable parses the runnable thread count out of /proc/loadavg
// contents such as "0.52 0.58 0.59 3/1234 5678".
func parseLoadavgRunnable(b []byte) (int64, bool) {
	i, spaces := 0, 0
	for ; i < len(b) && spaces < 3; i++ {
		if b[i] == ' ' {
			spaces++
		}
	}
	start := i
	var n int64
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		n = n*10 + int64(b[i]-'0')
	}
	if spaces < 3 || i == start || i == len(b) || b[i] != '/' {
		return 0, false
	}
	return n, true
}
