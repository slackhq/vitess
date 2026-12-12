//go:build review943bench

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

package smartconnpool_test

// Review benchmarks for slackhq/vitess#943. They use only the pool API that exists
// before the Snake scaffold (#942), so the same file runs on every commit:
//
//	go test -tags=review943bench -run=^$ -bench=Review943 -benchmem -count=6 ./go/pools/smartconnpool/
//
// With no PoolConfig the pool runs with Snake off, which is the default.

import (
	"context"
	"runtime"
	"testing"

	"vitess.io/vitess/go/pools/smartconnpool"
)

type review943BenchConn struct {
	setting *smartconnpool.Setting
	closed  bool
}

func (c *review943BenchConn) ApplySetting(_ context.Context, setting *smartconnpool.Setting) error {
	c.setting = setting
	return nil
}

func (c *review943BenchConn) ResetSetting(context.Context) error {
	c.setting = nil
	return nil
}

func (c *review943BenchConn) Setting() *smartconnpool.Setting { return c.setting }
func (c *review943BenchConn) IsClosed() bool                  { return c.closed }
func (c *review943BenchConn) Close()                          { c.closed = true }

func review943BenchPool(capacity int64) *smartconnpool.ConnPool[*review943BenchConn] {
	return smartconnpool.NewPool(&smartconnpool.Config[*review943BenchConn]{Capacity: capacity}).
		Open(func(context.Context) (*review943BenchConn, error) { return &review943BenchConn{}, nil }, nil)
}

// More connections than goroutines: no request ever waits.
func BenchmarkReview943_GetRecycle_NoWait(b *testing.B) {
	pool := review943BenchPool(int64(4 * runtime.GOMAXPROCS(0)))
	defer pool.Close()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, err := pool.Get(ctx, nil)
			if err != nil {
				b.Error(err)
				return
			}
			conn.Recycle()
		}
	})
}

// 4 connections, 16 goroutines per P: most requests go through the waitlist.
func BenchmarkReview943_GetRecycle_Contended(b *testing.B) {
	pool := review943BenchPool(4)
	defer pool.Close()
	ctx := context.Background()

	b.ReportAllocs()
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, err := pool.Get(ctx, nil)
			if err != nil {
				b.Error(err)
				return
			}
			runtime.Gosched()
			conn.Recycle()
		}
	})
}
