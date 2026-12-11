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
	"context"
	"sync/atomic"
)

type (
	waiterPayloadBytesKey struct{}

	// WaiterMemoryBudget tracks estimated memory across a tablet's pool waiters.
	WaiterMemoryBudget struct {
		bytes      atomic.Int64
		rejections atomic.Int64
	}
)

// WithWaiterPayloadBytes sets the estimated retained request payload, excluding fixed waiter overhead.
func WithWaiterPayloadBytes(ctx context.Context, bytes int64) context.Context {
	return context.WithValue(ctx, waiterPayloadBytesKey{}, max(bytes, 0))
}

// WithWaiterPayloadEstimate sets the estimate for the whole request, unless an
// outer call has already set one. Only a pool wait evaluates it.
func WithWaiterPayloadEstimate(ctx context.Context, estimate func() int64) context.Context {
	if ctx.Value(waiterPayloadBytesKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, waiterPayloadBytesKey{}, estimate)
}

// WaiterPayloadBytes returns the estimated retained request payload from ctx.
func WaiterPayloadBytes(ctx context.Context) int64 {
	switch value := ctx.Value(waiterPayloadBytesKey{}).(type) {
	case int64:
		return value
	case func() int64:
		return max(value(), 0)
	default:
		return 0
	}
}

func (b *WaiterMemoryBudget) Bytes() int64      { return b.bytes.Load() }
func (b *WaiterMemoryBudget) Rejections() int64 { return b.rejections.Load() }
func (b *WaiterMemoryBudget) Reject()           { b.rejections.Add(1) }
func (b *WaiterMemoryBudget) Track(bytes int64) { b.bytes.Add(bytes) }
func (b *WaiterMemoryBudget) Release(bytes int64) {
	b.bytes.Add(-bytes)
}

// TryReserve charges bytes without waiting if the shared total remains within limit.
func (b *WaiterMemoryBudget) TryReserve(bytes, limit int64) bool {
	for used := b.bytes.Load(); ; used = b.bytes.Load() {
		if bytes > limit-used {
			return false
		}
		if b.bytes.CompareAndSwap(used, used+bytes) {
			return true
		}
	}
}
