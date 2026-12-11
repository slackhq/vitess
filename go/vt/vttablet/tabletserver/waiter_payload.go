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

package tabletserver

import (
	"context"

	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

func withWaiterPayload(ctx context.Context, sql string, bindVariables map[string]*querypb.BindVariable, settings, postBeginQueries []string) context.Context {
	if loadshed.WaiterPayloadBytes(ctx) != 0 {
		return ctx
	}
	return loadshed.WithWaiterPayloadBytes(ctx, estimateWaiterPayloadBytes(sql, bindVariables, settings, postBeginQueries))
}

func estimateWaiterPayloadBytes(sql string, bindVariables map[string]*querypb.BindVariable, settings, postBeginQueries []string) int64 {
	// Charge backing storage even for empty strings and nil entries. Map bytes
	// are approximate: 24 bytes for the key and pointer, plus bucket overhead.
	bytes := int64(len(sql)) + 32*int64(len(bindVariables)) + 16*(int64(cap(settings))+int64(cap(postBeginQueries)))
	for name, bind := range bindVariables {
		bytes += int64(len(name)) + bind.CachedSize(true)
	}
	for _, setting := range settings {
		bytes += int64(len(setting))
	}
	for _, query := range postBeginQueries {
		bytes += int64(len(query))
	}
	return bytes
}
