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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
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

func TestWaiterPayloadEstimateIsLazy(t *testing.T) {
	calls := 0
	ctx := loadshed.WithWaiterPayloadEstimate(t.Context(), func() int64 {
		calls++
		return 0
	})
	assert.Same(t, ctx, withWaiterPayload(ctx, "select 1", nil, nil, nil))
	assert.Zero(t, calls)
	assert.Zero(t, loadshed.WaiterPayloadBytes(ctx))
	assert.Equal(t, 1, calls)
}

func TestExecuteChargesBindPayloadWhileWaiting(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := tabletenv.NewDefaultConfig()
	cfg.OltpReadPool.Size = 1
	cfg.Consolidator = tabletenv.Disable
	cfg.LoadshedOltpRead.Mode = tabletenv.LoadshedModeEnabled
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "keyspace", vtenv.NewTestEnv())
	defer db.Close()
	defer tsv.StopService()
	conn, err := tsv.qe.conns.Get(ctx, nil)
	require.NoError(t, err)
	defer conn.Recycle()

	const payloadBytes = 64 << 10
	binds := map[string]*querypb.BindVariable{"value": {Type: querypb.Type_VARBINARY, Value: make([]byte, payloadBytes)}}
	done := make(chan error, 1)
	go func() {
		_, err := tsv.Execute(ctx, tsv.sm.Target(), "select :value from test_table", binds, 0, 0, nil)
		done <- err
	}()
	budget := &tsv.Stats().WaiterMemoryBudget
	charged := assert.Eventually(t, func() bool { return budget.Bytes() >= payloadBytes }, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Execute did not exit after cancellation")
	}
	if charged {
		assert.Zero(t, budget.Bytes())
	}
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
