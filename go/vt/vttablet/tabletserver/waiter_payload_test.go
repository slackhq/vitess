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
	"testing"

	"github.com/stretchr/testify/assert"

	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
)

func TestWaiterPayloadEstimate(t *testing.T) {
	assert.Zero(t, estimateWaiterPayloadBytes("", nil, nil, nil))
	assert.EqualValues(t, 32+16*8, estimateWaiterPayloadBytes("", map[string]*querypb.BindVariable{"": nil}, make([]string, 1, 8), nil))

	const sql = "select :scalar where id in ::tuple"
	scalar := &querypb.BindVariable{Type: querypb.Type_VARBINARY, Value: make([]byte, 32, 128)}
	tuple := &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{
		{Type: querypb.Type_VARBINARY, Value: make([]byte, 128, 512)},
		{Type: querypb.Type_INT64, Value: []byte("12")},
	}}
	binds := map[string]*querypb.BindVariable{"scalar": scalar, "tuple": tuple, "nil": nil}
	settings := []string{"set sql_mode = ''", "set time_zone = '+00:00'"}
	postBegin := []string{"savepoint a", "savepoint b"}
	want := int64(len(sql)+len("scalar")+len("tuple")+len("nil")+len(settings[0])+len(settings[1])+len(postBegin[0])+len(postBegin[1])+3*32+4*16) + scalar.CachedSize(true) + tuple.CachedSize(true)
	assert.Equal(t, want, estimateWaiterPayloadBytes(sql, binds, settings, postBegin))
}

func TestWaiterPayloadPreservesCompositeEstimate(t *testing.T) {
	const sql = "select :value"
	binds := map[string]*querypb.BindVariable{"value": {Type: querypb.Type_INT64, Value: []byte("1")}}
	settings := []string{"set sql_mode = ''"}
	postBegin := []string{"savepoint a"}
	ctx := t.Context()
	full := withWaiterPayload(ctx, sql, binds, settings, postBegin)
	want := int64(len(sql)+len("value")+len(settings[0])+len(postBegin[0])+32+2*16) + binds["value"].CachedSize(true)
	assert.Equal(t, want, loadshed.WaiterPayloadBytes(full))
	assert.Zero(t, loadshed.WaiterPayloadBytes(ctx))
	assert.Same(t, full, withWaiterPayload(full, sql, binds, nil, nil))
}
