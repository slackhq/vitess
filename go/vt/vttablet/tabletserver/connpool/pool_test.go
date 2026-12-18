/*
Copyright 2019 The Vitess Authors.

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

package connpool

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/pools/smartconnpool"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/dbconfigs"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

type mutableTabletTypeEnv struct {
	tabletenv.Env
	tabletType        topodatapb.TabletType
	tabletTypeLookups int
}

func (e *mutableTabletTypeEnv) TabletType() topodatapb.TabletType {
	e.tabletTypeLookups++
	return e.tabletType
}

func TestLoadshedConfigRequiresAdapter(t *testing.T) {
	config := tabletenv.NewDefaultConfig()
	_, implementsPoolConfig := any(config).(smartconnpool.PoolConfig)
	assert.False(t, implementsPoolConfig)
}

func TestLoadshedConfigMissing(t *testing.T) {
	for _, config := range []*tabletenv.TabletConfig{nil, tabletenv.NewDefaultConfig()} {
		env := tabletenv.NewEnv(vtenv.NewTestEnv(), config, t.Name())
		adapter := loadshedPoolConfig{env: env}
		assert.Equal(t, loadshed.SnakeConfig{}, adapter.LoadshedConfig("UnknownPool"))
		if config == nil {
			assert.Equal(t, loadshed.SnakeConfig{}, adapter.LoadshedConfig("ConnPool"))
		}
	}
}

func TestAdmissionConfigOnlyForOltpReadPool(t *testing.T) {
	cfg := tabletenv.NewDefaultConfig()
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	longLane := int64(cfg.LoadshedOltpReadAdmission.LongLaneLimit(runtime.GOMAXPROCS(0)))
	assert.Equal(t, smartconnpool.AdmissionConfig{
		Toggleable:     true,
		LongLane:       longLane,
		StallMultiple:  2,
		MeanDecay:      time.Minute,
		MeanSeed:       2 * time.Millisecond,
		EscapeBackstop: 4,
	}, admissionConfig(env, "ConnPool"))
	off := NewPool(env, "ConnPool", tabletenv.ConnPoolConfig{Size: 16})
	assert.False(t, off.AdmissionEnabled())
	off.SetAdmissionTokenLimit(4)
	require.NoError(t, off.SetAdmissionEnabled(true), "the OLTP read pool can turn admission on at runtime")

	cfg.LoadshedOltpReadAdmission.Mode = tabletenv.AdmissionModeEnabled
	cfg.LoadshedOltpReadAdmission.FixedTokens = 12
	cfg.LoadshedOltpReadAdmission.StallTimer = true
	cfg.LoadshedOltpReadAdmission.StallMultiple = 3
	cfg.LoadshedOltpReadAdmission.MeanDecay = time.Second
	cfg.LoadshedOltpReadAdmission.MeanSeed = time.Millisecond
	cfg.LoadshedOltpReadAdmission.EscapeBackstop = 0
	assert.Equal(t, smartconnpool.AdmissionConfig{
		Enabled:       true,
		Toggleable:    true,
		Tokens:        12,
		LongLane:      longLane,
		StallTimer:    true,
		StallMultiple: 3,
		MeanDecay:     time.Second,
		MeanSeed:      time.Millisecond,
	}, admissionConfig(env, "ConnPool"))
	for _, name := range []string{"StreamConnPool", "TransactionPool", "FoundRowsPool", ""} {
		assert.Equal(t, smartconnpool.AdmissionConfig{}, admissionConfig(env, name), name)
	}
	assert.Equal(t, smartconnpool.AdmissionConfig{}, admissionConfig(tabletenv.NewEnv(vtenv.NewTestEnv(), nil, t.Name()), "ConnPool"))

	pool := NewPool(env, "ConnPool", tabletenv.ConnPoolConfig{Size: 16})
	assert.True(t, pool.AdmissionEnabled())
	assert.EqualValues(t, 12, pool.AdmissionTokenLimit())
	assert.True(t, pool.AdmissionStallTimer())
	assert.Equal(t, 3.0, pool.AdmissionStallMultiple())
	assert.Equal(t, time.Millisecond, pool.AdmissionCalmMean())
	assert.Zero(t, pool.AdmissionEscapeBackstop())
	stream := NewPool(env, "StreamConnPool", tabletenv.ConnPoolConfig{Size: 16})
	assert.False(t, stream.AdmissionEnabled())
	assert.Error(t, stream.SetAdmissionEnabled(true))
}

func TestLoadshedModeFollowsTabletType(t *testing.T) {
	cfg := tabletenv.NewDefaultConfig()
	cfg.LoadshedOltpReadDefaultPriority = 17
	cfg.LoadshedOlapReadDefaultPriority = 19
	cfg.TxThrottlerDefaultPriority = 23
	cfg.LoadshedTxDefaultPriority = 29
	require.NoError(t, cfg.LoadshedOltpRead.SetMode("enabled-replicas"))
	env := &mutableTabletTypeEnv{
		Env:        tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name()),
		tabletType: topodatapb.TabletType_PRIMARY,
	}
	adapter := loadshedPoolConfig{env: env}
	oltp := adapter.LoadshedConfig("ConnPool")
	assert.Equal(t, 17, oltp.DefaultPriority)
	assert.Equal(t, 19, adapter.LoadshedConfig("StreamConnPool").DefaultPriority)
	assert.Equal(t, 29, adapter.LoadshedConfig("TransactionPool").DefaultPriority)
	assert.Equal(t, 29, adapter.LoadshedConfig("FoundRowsPool").DefaultPriority)
	mode := oltp.Mode

	assert.Equal(t, loadshed.ModeOff, mode())

	env.tabletType = topodatapb.TabletType_REPLICA
	assert.Equal(t, loadshed.ModeEnabled, mode())

	env.tabletType = topodatapb.TabletType_RDONLY
	assert.Equal(t, loadshed.ModeEnabled, mode())

	env.tabletType = topodatapb.TabletType_UNKNOWN
	assert.Equal(t, loadshed.ModeOff, mode())
	assert.Equal(t, 4, env.tabletTypeLookups)

	for _, configured := range []tabletenv.LoadshedMode{tabletenv.LoadshedModeOff, tabletenv.LoadshedModeShadow, tabletenv.LoadshedModeEnabled} {
		require.NoError(t, cfg.LoadshedOltpRead.SetMode(string(configured)))
		assert.Equal(t, loadshed.Mode(configured), mode())
		assert.Equal(t, 4, env.tabletTypeLookups)
	}
}

func TestConnPoolGet(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	dbConn, err := connPool.Get(context.Background(), nil)
	if err != nil {
		t.Fatalf("should not get an error, but got: %v", err)
	}
	if dbConn == nil {
		t.Fatalf("db conn should not be nil")
	}
	dbConn.Recycle()
}

func TestConnPoolTimeout(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()

	cfg := tabletenv.ConnPoolConfig{
		Size:        1,
		Timeout:     time.Second,
		IdleTimeout: 10 * time.Second,
	}
	connPool := NewPool(tabletenv.NewEnv(vtenv.NewTestEnv(), nil, "PoolTest"), "TestPool", cfg)
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	dbConn, err := connPool.Get(context.Background(), nil)
	require.NoError(t, err)
	defer dbConn.Recycle()
	_, err = connPool.Get(context.Background(), nil)
	assert.EqualError(t, err, "connection pool timed out")
}

func TestConnPoolGetEmptyDebugConfig(t *testing.T) {
	db := fakesqldb.New(t)
	debugConn := dbconfigs.New(db.ConnParamsWithUname(""))
	defer db.Close()
	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, debugConn)
	im := callerid.NewImmediateCallerID("")
	ecid := callerid.NewEffectiveCallerID("p", "c", "sc")
	ctx := context.Background()
	ctx = callerid.NewContext(ctx, ecid, im)
	defer connPool.Close()
	dbConn, err := connPool.Get(ctx, nil)
	if err != nil {
		t.Fatalf("should not get an error, but got: %v", err)
	}
	if dbConn == nil {
		t.Fatalf("db conn should not be nil")
	}
	dbConn.Recycle()
}

func TestConnPoolGetAppDebug(t *testing.T) {
	db := fakesqldb.New(t)
	debugConn := dbconfigs.New(db.ConnParamsWithUname("debugUsername"))
	ctx := context.Background()
	im := callerid.NewImmediateCallerID("debugUsername")
	ecid := callerid.NewEffectiveCallerID("p", "c", "sc")
	ctx = callerid.NewContext(ctx, ecid, im)
	defer db.Close()
	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, debugConn)
	defer connPool.Close()
	dbConn, err := connPool.Get(ctx, nil)
	if err != nil {
		t.Fatalf("should not get an error, but got: %v", err)
	}
	if dbConn == nil {
		t.Fatalf("db conn should not be nil")
	}
	dbConn.Recycle()
	if !dbConn.Conn.IsClosed() {
		t.Fatalf("db conn should be closed after recycle")
	}
}

func TestConnPoolSetCapacity(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()

	assert.Panics(t, func() {
		_ = connPool.SetCapacity(context.Background(), -10)
	})
	err := connPool.SetCapacity(context.Background(), 10)
	assert.NoError(t, err)
	if connPool.Capacity() != 10 {
		t.Fatalf("capacity should be 10")
	}
}

// TestConnPoolMaxIdleCount tests the max idle count for the pool.
// The pool should close the idle connections if the idle count is more than the allowed idle count.
// Changing the pool capacity will affect the idle count allowed for that pool.
func TestConnPoolMaxIdleCount(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()

	cfg := tabletenv.ConnPoolConfig{
		Size:         5,
		MaxIdleCount: 2,
	}
	connPool := NewPool(tabletenv.NewEnv(vtenv.NewTestEnv(), nil, "PoolTest"), "TestPool", cfg)
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()

	assert.EqualValues(t, 5, connPool.Capacity(), "pool capacity should be 5")
	assert.EqualValues(t, 2, connPool.IdleCount(), "pool idle count should be 2")

	var conns []*PooledConn
	for i := 0; i < 3; i++ {
		conn, err := connPool.Get(context.Background(), nil)
		require.NoError(t, err)
		conns = append(conns, conn)
	}

	// after recycle - 1 idle connection
	conns[0].Recycle()
	assert.Zero(t, connPool.Metrics.IdleClosed(), "pool idle closed should be 0")

	// after recycle - 2 idle connection
	conns[1].Recycle()
	assert.Zero(t, connPool.Metrics.IdleClosed(), "pool idle closed should be 0")

	// after recycle - 3 idle connection, 1 will be closed
	conns[2].Recycle()
	assert.EqualValues(t, 1, connPool.Metrics.IdleClosed(), "pool idle closed should be 1")

	// changing the pool capacity will affect the idle count allowed for that pool.
	// If setting the capacity to lower value than max idle count.

	err := connPool.SetCapacity(context.Background(), 4)
	require.NoError(t, err)
	assert.EqualValues(t, 4, connPool.Capacity(), "pool capacity should be 4")
	assert.EqualValues(t, 2, connPool.IdleCount(), "pool idle count should be 2")

	err = connPool.SetCapacity(context.Background(), 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, connPool.Capacity(), "pool capacity should be 1")
	assert.EqualValues(t, 1, connPool.IdleCount(), "pool idle count should be changed to 1")
}

func TestConnPoolStatJSON(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	connPool := newPool()
	if connPool.StatsJSON() != "{}" {
		t.Fatalf("pool is closed, stats json should be empty; was: %q", connPool.StatsJSON())
	}
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	statsJSON := connPool.StatsJSON()
	if statsJSON == "" || statsJSON == "{}" {
		t.Fatalf("stats json should not be empty")
	}
}

func TestConnPoolStateWhilePoolIsClosed(t *testing.T) {
	connPool := newPool()
	assert.EqualValues(t, 0, connPool.Capacity(), "pool capacity should be 0 because it is still closed")
	assert.EqualValues(t, 0, connPool.Available(), "pool available connections should be 0 because it is still closed")
}

func TestConnPoolStateWhilePoolIsOpen(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	idleTimeout := 10 * time.Second
	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	assert.EqualValues(t, 100, connPool.Capacity(), "pool capacity should be 100")
	assert.EqualValues(t, 0, connPool.Metrics.WaitTime(), "pool wait time should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.WaitCount(), "pool wait count should be 0")
	assert.EqualValues(t, idleTimeout, connPool.IdleTimeout(), "pool idle timeout should be 0")
	assert.EqualValues(t, 100, connPool.Available(), "pool available connections should be 100")
	assert.EqualValues(t, 0, connPool.Active(), "pool active connections should be 0")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")

	dbConn, _ := connPool.Get(context.Background(), nil)
	assert.EqualValues(t, 99, connPool.Available(), "pool available connections should be 99")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 1, connPool.InUse(), "pool inUse connections should be 1")

	dbConn.Recycle()
	assert.EqualValues(t, 100, connPool.Available(), "pool available connections should be 100")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")
}

func TestConnPoolStateWithSettings(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()
	capacity := 5
	connPool := newPoolWithCapacity(capacity)
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	assert.EqualValues(t, 5, connPool.Available(), "pool available connections should be 5")
	assert.EqualValues(t, 0, connPool.Active(), "pool active connections should be 0")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.GetCount(), "pool get count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.GetSettingCount(), "pool get with settings should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	dbConn, err := connPool.Get(context.Background(), nil)
	require.NoError(t, err)
	assert.EqualValues(t, 4, connPool.Available(), "pool available connections should be 4")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 1, connPool.InUse(), "pool inUse connections should be 1")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 1")
	assert.EqualValues(t, 0, connPool.Metrics.GetSettingCount(), "pool get with settings should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	dbConn.Recycle()
	assert.EqualValues(t, 5, connPool.Available(), "pool available connections should be 5")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.GetSettingCount(), "pool get with settings should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	db.AddQuery("a", &sqltypes.Result{})
	sa := smartconnpool.NewSetting("a", "")
	dbConn, err = connPool.Get(context.Background(), sa)
	require.NoError(t, err)
	assert.EqualValues(t, 4, connPool.Available(), "pool available connections should be 4")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 1, connPool.InUse(), "pool inUse connections should be 1")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 1")
	assert.EqualValues(t, 1, connPool.Metrics.GetSettingCount(), "pool get with settings should be 1")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	dbConn.Recycle()
	assert.EqualValues(t, 5, connPool.Available(), "pool available connections should be 5")
	assert.EqualValues(t, 1, connPool.Active(), "pool active connections should be 1")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 1")
	assert.EqualValues(t, 1, connPool.Metrics.GetSettingCount(), "pool get with settings should be 1")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	// now showcasing diff and reset setting.
	// Steps 1: acquire all connection with same setting
	// Steps 2: put all back
	// Steps 3: acquire a connection with no setting - this will show reset setting count
	// Steps 4: acquire a connection with different setting - this will show diff setting count

	// Step 1
	var conns []*PooledConn
	for i := 0; i < capacity; i++ {
		dbConn, err = connPool.Get(context.Background(), sa)
		require.NoError(t, err)
		conns = append(conns, dbConn)
	}
	assert.EqualValues(t, 0, connPool.Available(), "pool available connections should be 0")
	assert.EqualValues(t, 5, connPool.Active(), "pool active connections should be 5")
	assert.EqualValues(t, 5, connPool.InUse(), "pool inUse connections should be 5")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 1")
	assert.EqualValues(t, 6, connPool.Metrics.GetSettingCount(), "pool get with settings should be 6")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	// Step 2
	for _, conn := range conns {
		conn.Recycle()
	}
	assert.EqualValues(t, 5, connPool.Available(), "pool available connections should be 5")
	assert.EqualValues(t, 5, connPool.Active(), "pool active connections should be 5")
	assert.EqualValues(t, 0, connPool.InUse(), "pool inUse connections should be 0")
	assert.EqualValues(t, 1, connPool.Metrics.GetCount(), "pool get count should be 1")
	assert.EqualValues(t, 6, connPool.Metrics.GetSettingCount(), "pool get with settings should be 6")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 0, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 0")

	// Step 3
	dbConn, err = connPool.Get(context.Background(), nil)
	require.NoError(t, err)
	assert.EqualValues(t, 4, connPool.Available(), "pool available connections should be 4")
	assert.EqualValues(t, 5, connPool.Active(), "pool active connections should be 5")
	assert.EqualValues(t, 1, connPool.InUse(), "pool inUse connections should be 1")
	assert.EqualValues(t, 2, connPool.Metrics.GetCount(), "pool get count should be 2")
	assert.EqualValues(t, 6, connPool.Metrics.GetSettingCount(), "pool get with settings should be 6")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 1, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 1")
	dbConn.Recycle()

	// Step 4
	db.AddQuery("b", &sqltypes.Result{})
	sb := smartconnpool.NewSetting("b", "")
	dbConn, err = connPool.Get(context.Background(), sb)
	require.NoError(t, err)
	assert.EqualValues(t, 4, connPool.Available(), "pool available connections should be 4")
	assert.EqualValues(t, 5, connPool.Active(), "pool active connections should be 5")
	assert.EqualValues(t, 1, connPool.InUse(), "pool inUse connections should be 1")
	assert.EqualValues(t, 2, connPool.Metrics.GetCount(), "pool get count should be 2")
	assert.EqualValues(t, 7, connPool.Metrics.GetSettingCount(), "pool get with settings should be 7")
	assert.EqualValues(t, 0, connPool.Metrics.DiffSettingCount(), "pool different settings count should be 0")
	assert.EqualValues(t, 1, connPool.Metrics.ResetSettingCount(), "pool reset settings count should be 1")
	dbConn.Recycle()
}

func TestPoolGetConnTime(t *testing.T) {
	db := fakesqldb.New(t)
	defer db.Close()

	connPool := newPool()
	params := dbconfigs.New(db.ConnParams())
	connPool.Open(params, params, params)
	defer connPool.Close()
	connPool.getConnTime.Reset()

	getTimeMap := connPool.getConnTime.Counts()
	assert.Zero(t, getTimeMap["PoolTest.GetWithSettings"])
	assert.Zero(t, getTimeMap["PoolTest.GetWithoutSettings"])

	dbConn, err := connPool.Get(context.Background(), nil)
	require.NoError(t, err)
	defer dbConn.Recycle()

	getTimeMap = connPool.getConnTime.Counts()
	assert.EqualValues(t, 1, getTimeMap["PoolTest.GetWithoutSettings"])
	assert.Zero(t, getTimeMap["PoolTest.GetWithSettings"])

	db.AddQuery("b", &sqltypes.Result{})
	sb := smartconnpool.NewSetting("b", "")
	dbConn, err = connPool.Get(context.Background(), sb)
	require.NoError(t, err)
	defer dbConn.Recycle()

	getTimeMap = connPool.getConnTime.Counts()
	assert.EqualValues(t, 1, getTimeMap["PoolTest.GetWithSettings"])
}

func newPool() *Pool {
	return newPoolWithCapacity(100)
}

func newPoolWithCapacity(capacity int) *Pool {
	return NewPool(tabletenv.NewEnv(vtenv.NewTestEnv(), nil, "PoolTest"), "TestPool", tabletenv.ConnPoolConfig{
		Size:        capacity,
		IdleTimeout: 10 * time.Second,
	})
}
