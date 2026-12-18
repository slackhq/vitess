/*
Copyright 2020 The Vitess Authors.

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

package tabletenv

import (
	"encoding/json"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/mysqlctl"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/throttler"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/yaml2"
)

func TestConfigParse(t *testing.T) {
	cfg := TabletConfig{
		DB: &dbconfigs.DBConfigs{
			Socket: "a",
			App: dbconfigs.UserConfig{
				User: "b",
			},
			Dba: dbconfigs.UserConfig{
				User: "c",
			},
		},
		OltpReadPool: ConnPoolConfig{
			Size:         16,
			Timeout:      10 * time.Second,
			IdleTimeout:  20 * time.Second,
			MaxLifetime:  50 * time.Second,
			MaxIdleCount: 8,
		},
		RowStreamer: RowStreamerConfig{
			MaxInnoDBTrxHistLen: 1000,
			MaxMySQLReplLagSecs: 400,
		},
		SchemaChangeReloadTimeout: 30 * time.Second,
		SchemaReloadInterval:      30 * time.Minute,
	}

	gotBytes, err := yaml2.Marshal(&cfg)
	require.NoError(t, err)
	wantBytes := `db:
  allprivs:
    password: '****'
  app:
    password: '****'
    user: b
  appdebug:
    password: '****'
  dba:
    password: '****'
    user: c
  filtered:
    password: '****'
  repl:
    password: '****'
  socket: a
gracePeriods: {}
healthcheck: {}
hotRowProtection: {}
olap: {}
olapReadPool: {}
oltp: {}
oltpReadPool:
  idleTimeoutSeconds: 20s
  maxLifetimeSeconds: 50s
  size: 16
  timeoutSeconds: 10s
replicationTracker: {}
rowStreamer:
  maxInnoDBTrxHistLen: 1000
  maxMySQLReplLagSecs: 400
schemaChangeReloadTimeout: 30s
schemaReloadIntervalSeconds: 30m0s
semiSyncMonitor: {}
txPool: {}
`
	assert.Equal(t, wantBytes, string(gotBytes))

	// Make sure things already set don't get overwritten,
	// and thing specified do overwrite.
	// OltpReadPool.TimeoutSeconds should not get overwritten.
	// DB.App.User should not get overwritten.
	// DB.Dba.User should get overwritten.
	inBytes := []byte(`db:
  socket: a
  dba:
    user: c
oltpReadPool:
  size: 16
  idleTimeoutSeconds: 20s
  maxIdleCount: 8
  maxLifetimeSeconds: 50s
`)
	gotCfg := cfg
	gotCfg.DB = cfg.DB.Clone()
	gotCfg.DB.Dba = dbconfigs.UserConfig{}
	err = yaml2.Unmarshal(inBytes, &gotCfg)
	require.NoError(t, err)
	assert.Equal(t, cfg, gotCfg)
}

func TestDefaultConfig(t *testing.T) {
	gotBytes, err := yaml2.Marshal(NewDefaultConfig())
	require.NoError(t, err)
	want := `consolidator: enable
consolidatorQueryWaiterCapMethod: fallthrough
consolidatorStreamQuerySize: 2097152
consolidatorStreamTotalSize: 134217728
gracePeriods:
  shutdownSeconds: 3s
healthcheck:
  degradedThresholdSeconds: 30s
  intervalSeconds: 20s
  unhealthyThresholdSeconds: 2h0m0s
hotRowProtection:
  maxConcurrency: 5
  maxGlobalQueueSize: 1000
  maxQueueSize: 20
  mode: disable
messagePostponeParallelism: 4
olap:
  txTimeoutSeconds: 30s
olapReadPool:
  idleTimeoutSeconds: 30m0s
  size: 200
oltp:
  maxRows: 10000
  queryTimeoutSeconds: 30s
  txTimeoutSeconds: 30s
oltpReadPool:
  idleTimeoutSeconds: 30m0s
  size: 16
queryCacheDoorkeeper: true
queryCacheMemory: 33554432
replicationTracker:
  heartbeatIntervalSeconds: 250ms
  mode: disable
rowStreamer:
  maxInnoDBTrxHistLen: 1000000
  maxMySQLReplLagSecs: 43200
schemaChangeReloadTimeout: 30s
schemaReloadIntervalSeconds: 30m0s
semiSyncMonitor:
  intervalSeconds: 10s
signalWhenSchemaChange: true
streamBufferSize: 32768
txPool:
  idleTimeoutSeconds: 30m0s
  size: 20
  timeoutSeconds: 1s
`
	utils.MustMatch(t, want, string(gotBytes))
}

func TestClone(t *testing.T) {
	queryLogHandler = ""
	txLogHandler = ""

	cfg1 := &TabletConfig{
		OltpReadPool: ConnPoolConfig{
			Size:        16,
			Timeout:     10 * time.Second,
			IdleTimeout: 20 * time.Second,
			MaxLifetime: 50 * time.Second,
		},
		RowStreamer: RowStreamerConfig{
			MaxInnoDBTrxHistLen: 1000000,
			MaxMySQLReplLagSecs: 43200,
		},
	}

	cfg2 := cfg1.Clone()
	assert.Equal(t, cfg1, cfg2)
	cfg1.OltpReadPool.Size = 10
	assert.NotEqual(t, cfg1, cfg2)
}

func TestFlags(t *testing.T) {
	fs := pflag.NewFlagSet("TestFlags", pflag.ContinueOnError)
	registerTabletEnvFlags(fs)
	want := *NewDefaultConfig()
	want.DB = &dbconfigs.DBConfigs{}
	assert.Equal(t, want.DB, currentConfig.DB)
	assert.Equal(t, want, currentConfig)

	// Simple Init.
	Init()
	want.OlapReadPool.IdleTimeout = 30 * time.Minute
	want.TxPool.IdleTimeout = 30 * time.Minute
	want.HotRowProtection.Mode = Disable
	want.Consolidator = Enable
	want.Healthcheck.Interval = 20 * time.Second
	want.Healthcheck.DegradedThreshold = 30 * time.Second
	want.Healthcheck.UnhealthyThreshold = 2 * time.Hour
	want.ReplicationTracker.HeartbeatInterval = time.Second
	want.ReplicationTracker.Mode = Disable
	assert.Equal(t, want.DB, currentConfig.DB)
	assert.Equal(t, want, currentConfig)

	enableHotRowProtection = true
	enableHotRowProtectionDryRun = true
	Init()
	want.HotRowProtection.Mode = Dryrun
	assert.Equal(t, want, currentConfig)

	enableHotRowProtection = true
	enableHotRowProtectionDryRun = false
	Init()
	want.HotRowProtection.Mode = Enable
	assert.Equal(t, want, currentConfig)

	enableHotRowProtection = false
	enableHotRowProtectionDryRun = true
	Init()
	want.HotRowProtection.Mode = Disable
	assert.Equal(t, want, currentConfig)

	enableHotRowProtection = false
	enableHotRowProtectionDryRun = false
	Init()
	want.HotRowProtection.Mode = Disable
	assert.Equal(t, want, currentConfig)

	enableConsolidator = true
	enableConsolidatorReplicas = true
	Init()
	want.Consolidator = NotOnPrimary
	assert.Equal(t, want, currentConfig)

	enableConsolidator = true
	enableConsolidatorReplicas = false
	Init()
	want.Consolidator = Enable
	assert.Equal(t, want, currentConfig)

	enableConsolidator = false
	enableConsolidatorReplicas = true
	Init()
	want.Consolidator = NotOnPrimary
	assert.Equal(t, want, currentConfig)

	enableConsolidator = false
	enableConsolidatorReplicas = false
	Init()
	want.Consolidator = Disable
	assert.Equal(t, want, currentConfig)

	enableHeartbeat = true
	heartbeatInterval = 1 * time.Second
	currentConfig.ReplicationTracker.Mode = ""
	currentConfig.ReplicationTracker.HeartbeatInterval = 0
	Init()
	want.ReplicationTracker.Mode = Heartbeat
	want.ReplicationTracker.HeartbeatInterval = time.Second
	assert.Equal(t, want, currentConfig)

	enableHeartbeat = false
	heartbeatInterval = 1 * time.Second
	currentConfig.ReplicationTracker.Mode = ""
	currentConfig.ReplicationTracker.HeartbeatInterval = 0
	Init()
	want.ReplicationTracker.Mode = Disable
	want.ReplicationTracker.HeartbeatInterval = time.Second
	assert.Equal(t, want, currentConfig)

	enableReplicationReporter = true
	heartbeatInterval = 1 * time.Second
	currentConfig.ReplicationTracker.Mode = ""
	currentConfig.ReplicationTracker.HeartbeatInterval = 0
	Init()
	want.ReplicationTracker.Mode = Polling
	want.ReplicationTracker.HeartbeatInterval = time.Second
	assert.Equal(t, want, currentConfig)

	healthCheckInterval = time.Second
	currentConfig.Healthcheck.Interval = 0
	Init()
	want.Healthcheck.Interval = time.Second
	assert.Equal(t, want, currentConfig)

	semiSyncMonitorInterval = time.Second
	currentConfig.SemiSyncMonitor.Interval = 0
	Init()
	want.SemiSyncMonitor.Interval = time.Second
	assert.Equal(t, want, currentConfig)

	degradedThreshold = 2 * time.Second
	currentConfig.Healthcheck.DegradedThreshold = 0
	Init()
	want.Healthcheck.DegradedThreshold = 2 * time.Second
	assert.Equal(t, want, currentConfig)

	unhealthyThreshold = 3 * time.Second
	currentConfig.Healthcheck.UnhealthyThreshold = 0
	Init()
	want.Healthcheck.UnhealthyThreshold = 3 * time.Second
	assert.Equal(t, want, currentConfig)

	transitionGracePeriod = 4 * time.Second
	currentConfig.GracePeriods.Transition = 0
	Init()
	want.GracePeriods.Transition = 4 * time.Second
	assert.Equal(t, want, currentConfig)

	currentConfig.SanitizeLogMessages = false
	Init()
	want.SanitizeLogMessages = false
	assert.Equal(t, want, currentConfig)

	currentConfig.SanitizeLogMessages = true
	Init()
	want.SanitizeLogMessages = true
	assert.Equal(t, want, currentConfig)
}

func TestLoadshedConfigDefaultsOff(t *testing.T) {
	cfg := NewDefaultConfig()

	assert.Equal(t, LoadshedModeOff, cfg.LoadshedOltpRead.ModeValue())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedOlapRead.ModeValue())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedTx.ModeValue())
	assert.NotZero(t, cfg.LoadshedOltpRead.TargetValue())
	assert.Equal(t, 8*time.Millisecond, cfg.LoadshedOlapRead.TargetValue())
	assert.NotZero(t, cfg.LoadshedTx.TargetValue())
	assert.Equal(t, sqlparser.MaxPriorityValue, cfg.LoadshedTxDefaultPriority)
	assert.Equal(t, sqlparser.MaxPriorityValue, cfg.LoadshedOltpReadDefaultPriority)
	assert.Equal(t, sqlparser.MaxPriorityValue, cfg.LoadshedOlapReadDefaultPriority)
}

func TestLoadshedZeroValueConfigDefaultsOff(t *testing.T) {
	cfg := &TabletConfig{}
	cfg.InitLoadshedConfig()

	oltp := cfg.LoadshedConfig("ConnPool")
	olap := cfg.LoadshedConfig("StreamConnPool")
	tx := cfg.LoadshedConfig("TransactionPool")

	assert.Equal(t, LoadshedModeOff, cfg.LoadshedOltpRead.ModeValue())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedOlapRead.ModeValue())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedTx.ModeValue())
	assert.Equal(t, LoadshedModeOff, oltp.ModeValue())
	assert.Equal(t, LoadshedModeOff, olap.ModeValue())
	assert.Equal(t, LoadshedModeOff, tx.ModeValue())
}

func TestLoadshedConfigIsIndependentPerPool(t *testing.T) {
	cfg := NewDefaultConfig()

	require.NoError(t, cfg.LoadshedOltpRead.SetMode("shadow"))
	cfg.LoadshedOltpRead.SetTarget(time.Second)
	cfg.LoadshedOltpRead.SetInitialTarget(2 * time.Second)
	cfg.LoadshedOltpRead.SetIntervalRatio(10)

	assert.Equal(t, LoadshedModeShadow, cfg.LoadshedOltpRead.ModeValue())
	assert.True(t, cfg.LoadshedOltpRead.IsShadow())
	assert.False(t, cfg.LoadshedOltpRead.IsEnabled())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedOlapRead.ModeValue())
	assert.Equal(t, LoadshedModeOff, cfg.LoadshedTx.ModeValue())
	assert.NotEqual(t, cfg.LoadshedOltpRead.TargetValue(), cfg.LoadshedTx.TargetValue())
	assert.NotEqual(t, cfg.LoadshedOltpRead.InitialTargetValue(), cfg.LoadshedTx.InitialTargetValue())
	assert.NotEqual(t, cfg.LoadshedOltpRead.IntervalRatioValue(), cfg.LoadshedTx.IntervalRatioValue())
}

func TestLoadshedModeEffectiveMode(t *testing.T) {
	tests := []struct {
		name       string
		mode       LoadshedMode
		tabletType topodatapb.TabletType
		want       loadshed.Mode
	}{
		{name: "off primary", mode: LoadshedModeOff, tabletType: topodatapb.TabletType_PRIMARY, want: loadshed.ModeOff},
		{name: "shadow replica", mode: LoadshedModeShadow, tabletType: topodatapb.TabletType_REPLICA, want: loadshed.ModeShadow},
		{name: "enabled primary", mode: LoadshedModeEnabled, tabletType: topodatapb.TabletType_PRIMARY, want: loadshed.ModeEnabled},
		{name: "enabled replicas primary", mode: LoadshedModeEnabledReplicas, tabletType: topodatapb.TabletType_PRIMARY, want: loadshed.ModeOff},
		{name: "enabled replicas replica", mode: LoadshedModeEnabledReplicas, tabletType: topodatapb.TabletType_REPLICA, want: loadshed.ModeEnabled},
		{name: "enabled replicas rdonly", mode: LoadshedModeEnabledReplicas, tabletType: topodatapb.TabletType_RDONLY, want: loadshed.ModeEnabled},
		{name: "enabled replicas unknown", mode: LoadshedModeEnabledReplicas, tabletType: topodatapb.TabletType_UNKNOWN, want: loadshed.ModeOff},
		{name: "enabled replicas spare", mode: LoadshedModeEnabledReplicas, tabletType: topodatapb.TabletType_SPARE, want: loadshed.ModeOff},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.mode.EffectiveMode(tt.tabletType))
		})
	}
}

func TestLoadshedInitialTargetFallsBackToTarget(t *testing.T) {
	cfg := NewDefaultConfig()

	assert.Zero(t, cfg.LoadshedOltpRead.InitialTargetValue())
	assert.Equal(t, cfg.LoadshedOltpRead.TargetValue(), cfg.LoadshedOltpRead.EffectiveInitialTargetValue())

	cfg.LoadshedOltpRead.SetTarget(7 * time.Millisecond)
	assert.Equal(t, 7*time.Millisecond, cfg.LoadshedOltpRead.EffectiveInitialTargetValue())

	cfg.LoadshedOltpRead.SetInitialTarget(17 * time.Millisecond)
	assert.Equal(t, 17*time.Millisecond, cfg.LoadshedOltpRead.EffectiveInitialTargetValue())
}

func TestLoadshedConfigValidation(t *testing.T) {
	tests := []struct {
		name          string
		target        time.Duration
		initialTarget time.Duration
		intervalRatio float64
	}{
		{name: "zero target", target: 0, intervalRatio: 20},
		{name: "negative target", target: -time.Nanosecond, intervalRatio: 20},
		{name: "negative initial target", target: time.Millisecond, initialTarget: -time.Nanosecond, intervalRatio: 20},
		{name: "zero interval ratio", target: time.Millisecond, intervalRatio: 0},
		{name: "negative interval ratio", target: time.Millisecond, intervalRatio: -1},
		{name: "NaN interval ratio", target: time.Millisecond, intervalRatio: math.NaN()},
		{name: "infinite interval ratio", target: time.Millisecond, intervalRatio: math.Inf(1)},
		{name: "target interval below one nanosecond", target: time.Nanosecond, intervalRatio: 0.5},
		{name: "initial interval below one nanosecond", target: 2 * time.Nanosecond, initialTarget: time.Nanosecond, intervalRatio: 0.5},
		{name: "target interval overflow", target: time.Duration(math.MaxInt64), intervalRatio: 2},
		{name: "initial interval overflow", target: time.Nanosecond, initialTarget: time.Duration(math.MaxInt64), intervalRatio: 2},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Error(t, validateLoadshedConfig(test.target, test.initialTarget, test.intervalRatio))
		})
	}

	assert.NoError(t, validateLoadshedConfig(time.Nanosecond, 0, 1))
	assert.NoError(t, validateLoadshedConfig(5*time.Millisecond, 10*time.Millisecond, 20))
}

func TestTabletConfigVerifyLoadshedConfig(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*TabletConfig)
	}{
		{
			name: "OLTP read",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOltpRead.Target = 0
			},
		},
		{
			name: "OLAP read",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOlapRead.InitialTarget = -time.Nanosecond
			},
		},
		{
			name: "transaction",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedTx.IntervalRatio = math.NaN()
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := NewDefaultConfig()
			test.mutate(cfg)
			assert.Error(t, cfg.Verify())
		})
	}
}

func TestLoadshedConfigSettersPreserveValidConfig(t *testing.T) {
	cfg := NewDefaultConfig()
	loadshedConfig := &cfg.LoadshedOltpRead
	target := loadshedConfig.TargetValue()
	initialTarget := loadshedConfig.InitialTargetValue()
	intervalRatio := loadshedConfig.IntervalRatioValue()

	assert.Error(t, loadshedConfig.SetTarget(0))
	assert.Error(t, loadshedConfig.SetInitialTarget(-time.Nanosecond))
	assert.Error(t, loadshedConfig.SetIntervalRatio(math.NaN()))

	assert.Equal(t, target, loadshedConfig.TargetValue())
	assert.Equal(t, initialTarget, loadshedConfig.InitialTargetValue())
	assert.Equal(t, intervalRatio, loadshedConfig.IntervalRatioValue())
}

func TestLoadshedConfigConcurrentSnapshot(t *testing.T) {
	cfg := NewDefaultConfig()
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := range 100 {
			cfg.LoadshedOltpRead.SetInitialTarget(time.Duration(i))
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			cfg.Clone()
			_, err := json.Marshal(cfg)
			assert.NoError(t, err)
		}
	}()

	wg.Wait()
}

func TestLoadshedConfigConcurrentIntervals(t *testing.T) {
	for _, test := range []struct {
		name          string
		initialTarget time.Duration
	}{
		{name: "fallback initial target"},
		{name: "explicit initial target", initialTarget: 1 << 62},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := NewDefaultConfig()
			config := &cfg.LoadshedOltpRead
			config.SetIntervalRatio(1)
			config.SetTarget(1 << 62)
			config.SetInitialTarget(test.initialTarget)
			codel := cfg.LoadshedConfig("ConnPool").CoDelConfig()

			var wg sync.WaitGroup
			wg.Add(1)
			defer wg.Wait()
			go func() {
				defer wg.Done()
				for range 10000 {
					config.SetTarget(time.Nanosecond)
					if test.initialTarget != 0 {
						config.SetInitialTarget(time.Nanosecond)
					}
					config.SetIntervalRatio(1 << 62)
					config.SetIntervalRatio(1)
					config.SetInitialTarget(test.initialTarget)
					config.SetTarget(1 << 62)
				}
			}()

			for range 10000 {
				require.Contains(t, []int64{1, 1 << 62}, codel.IntervalNs())
				require.Contains(t, []int64{1, 1 << 62}, codel.InitialIntervalNs())
			}
		})
	}
}

func TestLoadshedFlagsAreIndependentPerPool(t *testing.T) {
	original := currentConfig
	t.Cleanup(func() { currentConfig = original })

	currentConfig = *NewDefaultConfig()
	fs := pflag.NewFlagSet("TestLoadshedFlags", pflag.ContinueOnError)
	registerTabletEnvFlags(fs)

	assert.Equal(t, LoadshedModeOff, currentConfig.LoadshedOlapRead.Mode)
	assert.Equal(t, 8*time.Millisecond, currentConfig.LoadshedOlapRead.Target)

	require.NoError(t, fs.Set("loadshed-oltp-read-mode", "enabled-replicas"))
	require.NoError(t, fs.Set("loadshed-oltp-read-default-priority", "17"))
	require.NoError(t, fs.Set("loadshed-oltp-read-target", "7ms"))
	require.NoError(t, fs.Set("loadshed-oltp-read-initial-target", "17ms"))
	require.NoError(t, fs.Set("loadshed-olap-read-mode", "enabled"))
	require.NoError(t, fs.Set("loadshed-olap-read-default-priority", "19"))
	require.NoError(t, fs.Set("loadshed-olap-read-target", "9ms"))
	require.NoError(t, fs.Set("loadshed-tx-target", "11ms"))
	require.NoError(t, fs.Set("loadshed-tx-initial-target", "23ms"))
	require.NoError(t, fs.Set("loadshed-tx-default-priority", "29"))
	require.NoError(t, fs.Set("tx-throttler-default-priority", "0"))

	assert.Equal(t, LoadshedModeEnabledReplicas, currentConfig.LoadshedOltpRead.Mode)
	assert.Equal(t, 17, currentConfig.LoadshedOltpReadDefaultPriority)
	assert.Equal(t, 7*time.Millisecond, currentConfig.LoadshedOltpRead.Target)
	assert.Equal(t, 17*time.Millisecond, currentConfig.LoadshedOltpRead.InitialTarget)
	assert.Equal(t, LoadshedModeEnabled, currentConfig.LoadshedOlapRead.Mode)
	assert.Equal(t, 19, currentConfig.LoadshedOlapReadDefaultPriority)
	assert.Equal(t, 9*time.Millisecond, currentConfig.LoadshedOlapRead.Target)
	assert.Equal(t, LoadshedModeOff, currentConfig.LoadshedTx.Mode)
	assert.Equal(t, 11*time.Millisecond, currentConfig.LoadshedTx.Target)
	assert.Equal(t, 23*time.Millisecond, currentConfig.LoadshedTx.InitialTarget)
	assert.Equal(t, 29, currentConfig.LoadshedTxDefaultPriority)
	assert.Equal(t, 0, currentConfig.TxThrottlerDefaultPriority)
	assert.NoError(t, currentConfig.Verify())
}

func TestAdmissionFlags(t *testing.T) {
	original := currentConfig
	t.Cleanup(func() { currentConfig = original })

	currentConfig = *NewDefaultConfig()
	assert.False(t, currentConfig.LoadshedOltpReadAdmission.IsEnabled())
	assert.Equal(t, 48, currentConfig.LoadshedOltpReadAdmission.LongLaneLimit(8))
	assert.Equal(t, 64, currentConfig.LoadshedOltpReadAdmission.LongLaneLimit(16))

	fs := pflag.NewFlagSet("TestAdmissionFlags", pflag.ContinueOnError)
	registerTabletEnvFlags(fs)
	require.Error(t, fs.Set("loadshed-oltp-read-admission-mode", "shadow"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-mode", "enabled"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-fixed-tokens", "12"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-long-lane", "2"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-long-lane-min", "5"))
	assert.False(t, currentConfig.LoadshedOltpReadAdmission.StallTimer)
	assert.Equal(t, 2.0, currentConfig.LoadshedOltpReadAdmission.StallMultiple)
	assert.Equal(t, time.Minute, currentConfig.LoadshedOltpReadAdmission.MeanDecay)
	assert.Equal(t, 2*time.Millisecond, currentConfig.LoadshedOltpReadAdmission.MeanSeed)
	assert.Equal(t, 4.0, currentConfig.LoadshedOltpReadAdmission.EscapeBackstop)
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-stall-timer", "true"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-stall-multiple", "3.5"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-mean-decay", "30s"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-mean-seed", "5ms"))
	require.NoError(t, fs.Set("loadshed-oltp-read-admission-escape-backstop", "0"))

	assert.Equal(t, AdmissionConfig{
		Mode:           AdmissionModeEnabled,
		FixedTokens:    12,
		LongLane:       2,
		LongLaneMin:    5,
		StallTimer:     true,
		StallMultiple:  3.5,
		MeanDecay:      30 * time.Second,
		MeanSeed:       5 * time.Millisecond,
		EscapeBackstop: 0,
	}, currentConfig.LoadshedOltpReadAdmission)
	assert.True(t, currentConfig.LoadshedOltpReadAdmission.IsEnabled())
	assert.Equal(t, 5, currentConfig.LoadshedOltpReadAdmission.LongLaneLimit(2))
	assert.Equal(t, 8, currentConfig.LoadshedOltpReadAdmission.LongLaneLimit(4))

	currentConfig.OltpReadPool.Size = 16
	require.NoError(t, currentConfig.Verify())
	for flag, value := range map[string]string{
		"loadshed-oltp-read-admission-stall-multiple":  "+Inf",
		"loadshed-oltp-read-admission-escape-backstop": "Inf",
	} {
		before := currentConfig.LoadshedOltpReadAdmission
		require.NoError(t, fs.Set(flag, value), "pflag parses %s", value)
		assert.ErrorContains(t, currentConfig.Verify(), flag+" must be", "%s=%s", flag, value)
		currentConfig.LoadshedOltpReadAdmission = before
	}
}

func TestVerifyAdmissionConfig(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*AdmissionConfig)
		err    string
	}{
		{name: "default", modify: func(*AdmissionConfig) {}},
		{name: "off ignores tokens", modify: func(c *AdmissionConfig) { c.FixedTokens = 1000 }},
		{name: "enabled", modify: func(c *AdmissionConfig) { c.Mode, c.FixedTokens = AdmissionModeEnabled, 10 }},
		{name: "enabled at pool size", modify: func(c *AdmissionConfig) { c.Mode, c.FixedTokens = AdmissionModeEnabled, 16 }},
		{name: "enabled without tokens", modify: func(c *AdmissionConfig) { c.Mode = AdmissionModeEnabled }, err: "fixed-tokens must be > 0"},
		{name: "tokens above pool size", modify: func(c *AdmissionConfig) { c.Mode, c.FixedTokens = AdmissionModeEnabled, 17 }, err: "must be <= --queryserver-config-pool-size"},
		{name: "negative tokens", modify: func(c *AdmissionConfig) { c.FixedTokens = -1 }, err: "fixed-tokens must be >= 0"},
		{name: "negative long lane", modify: func(c *AdmissionConfig) { c.LongLane = -1 }, err: "long-lane must be >= 0"},
		{name: "negative long lane min", modify: func(c *AdmissionConfig) { c.LongLaneMin = -1 }, err: "long-lane-min must be >= 0"},
		{name: "stall timer", modify: func(c *AdmissionConfig) {
			c.Mode, c.FixedTokens, c.StallTimer, c.StallMultiple, c.EscapeBackstop = AdmissionModeEnabled, 10, true, 0.5, 0
		}},
		{name: "zero stall multiple", modify: func(c *AdmissionConfig) { c.StallMultiple = 0 }, err: "stall-multiple must be > 0"},
		{name: "negative stall multiple", modify: func(c *AdmissionConfig) { c.StallMultiple = -1 }, err: "stall-multiple must be > 0"},
		{name: "NaN stall multiple", modify: func(c *AdmissionConfig) { c.StallMultiple = math.NaN() }, err: "stall-multiple must be > 0"},
		{name: "infinite stall multiple", modify: func(c *AdmissionConfig) { c.StallMultiple = math.Inf(1) }, err: "stall-multiple must be > 0 and finite"},
		{name: "huge stall multiple", modify: func(c *AdmissionConfig) { c.StallMultiple = math.MaxFloat64 }},
		{name: "zero mean decay", modify: func(c *AdmissionConfig) { c.MeanDecay = 0 }, err: "mean-decay must be > 0"},
		{name: "zero mean seed", modify: func(c *AdmissionConfig) { c.MeanSeed = 0 }, err: "mean-seed must be > 0"},
		{name: "negative escape backstop", modify: func(c *AdmissionConfig) { c.EscapeBackstop = -1 }, err: "escape-backstop must be >= 0"},
		{name: "NaN escape backstop", modify: func(c *AdmissionConfig) { c.EscapeBackstop = math.NaN() }, err: "escape-backstop must be >= 0 and finite"},
		{name: "infinite escape backstop", modify: func(c *AdmissionConfig) { c.EscapeBackstop = math.Inf(1) }, err: "escape-backstop must be >= 0 and finite"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := NewDefaultConfig()
			cfg.OltpReadPool.Size = 16
			tt.modify(&cfg.LoadshedOltpReadAdmission)
			err := cfg.Verify()
			if tt.err == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.err)
			}
		})
	}
}

func TestLoadshedConfigWiring(t *testing.T) {
	cfg := NewDefaultConfig()
	oltp := cfg.LoadshedConfig("ConnPool")
	olap := cfg.LoadshedConfig("StreamConnPool")
	tx := cfg.LoadshedConfig("TransactionPool")
	foundRows := cfg.LoadshedConfig("FoundRowsPool")
	unknown := cfg.LoadshedConfig("UnknownPool")
	oltpCoDel := oltp.CoDelConfig()
	olapCoDel := olap.CoDelConfig()
	txCoDel := tx.CoDelConfig()
	foundRowsCoDel := foundRows.CoDelConfig()

	assert.Same(t, &cfg.LoadshedOltpRead, oltp)
	assert.Same(t, &cfg.LoadshedOlapRead, olap)
	assert.Same(t, &cfg.LoadshedTx, tx)
	assert.Same(t, tx, foundRows)
	assert.Equal(t, LoadshedModeOff, oltp.ModeValue())
	assert.Equal(t, cfg.LoadshedOltpRead.TargetValue().Nanoseconds(), oltpCoDel.TargetNs())
	assert.Equal(t, cfg.LoadshedOltpRead.EffectiveInitialTargetValue().Nanoseconds(), oltpCoDel.InitialTargetNs())
	assert.Equal(t, time.Duration(float64(cfg.LoadshedOltpRead.TargetValue())*cfg.LoadshedOltpRead.IntervalRatioValue()).Nanoseconds(), oltpCoDel.IntervalNs())
	assert.Equal(t, time.Duration(float64(cfg.LoadshedOltpRead.EffectiveInitialTargetValue())*cfg.LoadshedOltpRead.IntervalRatioValue()).Nanoseconds(), oltpCoDel.InitialIntervalNs())
	assert.Equal(t, LoadshedModeOff, tx.ModeValue())
	assert.Equal(t, LoadshedModeOff, olap.ModeValue())
	assert.Equal(t, cfg.LoadshedOlapRead.TargetValue().Nanoseconds(), olapCoDel.TargetNs())
	assert.Equal(t, cfg.LoadshedTx.TargetValue().Nanoseconds(), txCoDel.TargetNs())
	assert.Equal(t, tx.ModeValue(), foundRows.ModeValue())
	assert.Equal(t, txCoDel.TargetNs(), foundRowsCoDel.TargetNs())
	assert.Equal(t, txCoDel.IntervalNs(), foundRowsCoDel.IntervalNs())
	assert.Nil(t, unknown)
	var nilConfig *TabletConfig
	assert.Nil(t, nilConfig.LoadshedConfig("ConnPool"))

	require.NoError(t, cfg.LoadshedOltpRead.SetMode("enabled-replicas"))
	cfg.LoadshedOltpRead.SetTarget(10 * time.Millisecond)
	cfg.LoadshedOltpRead.SetInitialTarget(15 * time.Millisecond)
	cfg.LoadshedOltpRead.SetIntervalRatio(5)
	require.NoError(t, cfg.LoadshedOlapRead.SetMode("enabled"))
	cfg.LoadshedOlapRead.SetTarget(12 * time.Millisecond)
	require.NoError(t, cfg.LoadshedTx.SetMode("shadow"))
	cfg.LoadshedTx.SetTarget(20 * time.Millisecond)

	assert.Equal(t, LoadshedModeEnabledReplicas, oltp.ModeValue())
	assert.Equal(t, LoadshedModeEnabled, olap.ModeValue())
	assert.Equal(t, (12 * time.Millisecond).Nanoseconds(), olapCoDel.TargetNs())
	assert.Equal(t, (10 * time.Millisecond).Nanoseconds(), oltpCoDel.TargetNs())
	assert.Equal(t, (15 * time.Millisecond).Nanoseconds(), oltpCoDel.InitialTargetNs())
	assert.Equal(t, (50 * time.Millisecond).Nanoseconds(), oltpCoDel.IntervalNs())
	assert.Equal(t, (75 * time.Millisecond).Nanoseconds(), oltpCoDel.InitialIntervalNs())
	assert.Equal(t, LoadshedModeShadow, tx.ModeValue())
	assert.Equal(t, (20 * time.Millisecond).Nanoseconds(), txCoDel.TargetNs())
	assert.Equal(t, LoadshedModeShadow, foundRows.ModeValue())
}

func TestVerifyLoadshedPriorities(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*TabletConfig)
	}{
		{
			name: "negative OLTP read priority",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOltpReadDefaultPriority = -1
			},
		},
		{
			name: "OLTP read priority above maximum",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOltpReadDefaultPriority = sqlparser.MaxPriorityValue + 1
			},
		},
		{
			name: "negative OLAP read priority",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOlapReadDefaultPriority = -1
			},
		},
		{
			name: "OLAP read priority above maximum",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedOlapReadDefaultPriority = sqlparser.MaxPriorityValue + 1
			},
		},
		{
			name: "negative transaction priority",
			mutate: func(cfg *TabletConfig) {
				cfg.TxThrottlerDefaultPriority = -1
			},
		},
		{
			name: "transaction priority above maximum",
			mutate: func(cfg *TabletConfig) {
				cfg.TxThrottlerDefaultPriority = sqlparser.MaxPriorityValue + 1
			},
		},
		{
			name: "negative loadshed transaction priority",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedTxDefaultPriority = -1
			},
		},
		{
			name: "loadshed transaction priority above maximum",
			mutate: func(cfg *TabletConfig) {
				cfg.LoadshedTxDefaultPriority = sqlparser.MaxPriorityValue + 1
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := NewDefaultConfig()
			test.mutate(cfg)
			require.Error(t, cfg.Verify())
		})
	}
}

func TestVerifyAcceptsLoadshedTxDefaultPriorityBounds(t *testing.T) {
	for _, priority := range []int{loadshed.PriorityUndroppable, sqlparser.MaxPriorityValue} {
		cfg := NewDefaultConfig()
		cfg.LoadshedTxDefaultPriority = priority
		assert.NoError(t, cfg.Verify(), "priority %d", priority)
	}
}

func TestTxThrottlerConfigFlag(t *testing.T) {
	f := NewTxThrottlerConfigFlag()
	defaultMaxReplicationLagModuleConfig := throttler.DefaultMaxReplicationLagModuleConfig().Configuration

	{
		assert.Nil(t, f.Set(defaultMaxReplicationLagModuleConfig.String()))
		assert.Equal(t, defaultMaxReplicationLagModuleConfig.String(), f.String())
		assert.Equal(t, "string", f.Type())
	}
	{
		defaultMaxReplicationLagModuleConfig.TargetReplicationLagSec = 5
		assert.Nil(t, f.Set(defaultMaxReplicationLagModuleConfig.String()))
		assert.NotNil(t, f.Get())
		assert.Equal(t, int64(5), f.Get().TargetReplicationLagSec)
	}
	{
		assert.NotNil(t, f.Set("should not parse"))
	}
}

func TestVerifyTxThrottlerConfig(t *testing.T) {
	defaultMaxReplicationLagModuleConfig := throttler.DefaultMaxReplicationLagModuleConfig().Configuration
	invalidMaxReplicationLagModuleConfig := throttler.DefaultMaxReplicationLagModuleConfig().Configuration
	invalidMaxReplicationLagModuleConfig.TargetReplicationLagSec = -1

	type testConfig struct {
		Name              string
		ExpectedErrorCode vtrpcpb.Code
		//
		EnableTxThrottler           bool
		TxThrottlerConfig           *TxThrottlerConfigFlag
		TxThrottlerHealthCheckCells []string
		TxThrottlerTabletTypes      *topoproto.TabletTypeListFlag
		TxThrottlerDefaultPriority  int
	}

	tests := []testConfig{
		{
			// default (disabled)
			Name:              "default",
			EnableTxThrottler: false,
		},
		{
			// enabled with invalid throttler config
			Name:              "enabled invalid config",
			ExpectedErrorCode: vtrpcpb.Code_INVALID_ARGUMENT,
			EnableTxThrottler: true,
			TxThrottlerConfig: &TxThrottlerConfigFlag{invalidMaxReplicationLagModuleConfig},
		},
		{
			// enabled with good config (default/replica tablet type)
			Name:                        "enabled",
			EnableTxThrottler:           true,
			TxThrottlerConfig:           &TxThrottlerConfigFlag{defaultMaxReplicationLagModuleConfig},
			TxThrottlerHealthCheckCells: []string{"cell1"},
		},
		{
			// enabled + replica and rdonly tablet types
			Name:                        "enabled plus rdonly",
			EnableTxThrottler:           true,
			TxThrottlerConfig:           &TxThrottlerConfigFlag{defaultMaxReplicationLagModuleConfig},
			TxThrottlerHealthCheckCells: []string{"cell1"},
			TxThrottlerTabletTypes: &topoproto.TabletTypeListFlag{
				topodatapb.TabletType_REPLICA,
				topodatapb.TabletType_RDONLY,
			},
		},
		{
			// enabled without tablet types
			Name:                        "enabled without tablet types",
			ExpectedErrorCode:           vtrpcpb.Code_FAILED_PRECONDITION,
			EnableTxThrottler:           true,
			TxThrottlerConfig:           &TxThrottlerConfigFlag{defaultMaxReplicationLagModuleConfig},
			TxThrottlerHealthCheckCells: []string{"cell1"},
			TxThrottlerTabletTypes:      &topoproto.TabletTypeListFlag{},
		},
		{
			// enabled + disallowed tablet type
			Name:                        "enabled disallowed tablet type",
			ExpectedErrorCode:           vtrpcpb.Code_INVALID_ARGUMENT,
			EnableTxThrottler:           true,
			TxThrottlerConfig:           &TxThrottlerConfigFlag{defaultMaxReplicationLagModuleConfig},
			TxThrottlerHealthCheckCells: []string{"cell1"},
			TxThrottlerTabletTypes:      &topoproto.TabletTypeListFlag{topodatapb.TabletType_DRAINED},
		},
		{
			// enabled + disallowed priority
			Name:                        "enabled disallowed priority",
			ExpectedErrorCode:           vtrpcpb.Code_INVALID_ARGUMENT,
			EnableTxThrottler:           true,
			TxThrottlerConfig:           &TxThrottlerConfigFlag{defaultMaxReplicationLagModuleConfig},
			TxThrottlerDefaultPriority:  12345,
			TxThrottlerHealthCheckCells: []string{"cell1"},
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			config := defaultConfig
			config.EnableTxThrottler = test.EnableTxThrottler
			if test.TxThrottlerConfig == nil {
				test.TxThrottlerConfig = NewTxThrottlerConfigFlag()
			}
			config.TxThrottlerConfig = test.TxThrottlerConfig
			config.TxThrottlerHealthCheckCells = test.TxThrottlerHealthCheckCells
			config.TxThrottlerDefaultPriority = test.TxThrottlerDefaultPriority
			if test.TxThrottlerTabletTypes != nil {
				config.TxThrottlerTabletTypes = test.TxThrottlerTabletTypes
			}

			err := config.verifyTxThrottlerConfig()
			if test.ExpectedErrorCode == vtrpcpb.Code_OK {
				assert.Nil(t, err)
			} else {
				assert.NotNil(t, err)
				assert.Equal(t, test.ExpectedErrorCode, vterrors.Code(err))
			}
		})
	}
}

func TestVerifyUnmanagedTabletConfig(t *testing.T) {
	oldDisableActiveReparents := mysqlctl.DisableActiveReparents
	defer func() {
		mysqlctl.DisableActiveReparents = oldDisableActiveReparents
	}()

	config := defaultConfig

	db := fakesqldb.New(t)
	defer db.Close()

	params := db.ConnParams()
	config.DB = dbconfigs.NewTestDBConfigs(*params, *params, "")

	// By default, unmanaged mode should be false
	err := config.verifyUnmanagedTabletConfig()
	assert.Nil(t, err)

	config.Unmanaged = true
	err = config.verifyUnmanagedTabletConfig()
	assert.EqualError(t, err, "no connection parameters specified but unmanaged mode specified")

	config.DB.Socket = db.ConnParams().UnixSocket
	err = config.verifyUnmanagedTabletConfig()
	assert.EqualError(t, err, "database app user not specified")

	config.DB.App.User = "testUser"
	err = config.verifyUnmanagedTabletConfig()
	assert.EqualError(t, err, "database app user password not specified")

	config.DB.App.Password = "testPassword"
	err = config.verifyUnmanagedTabletConfig()
	assert.Nil(t, err)

	dbconfigs.SetDbCredentialsFilePath("./data/db_credentials.json")
	defer dbconfigs.SetDbCredentialsFilePath("")
	config.DB.App.Password = ""

	err = config.verifyUnmanagedTabletConfig()
	assert.Nil(t, err)
	assert.Equal(t, "testPassword", config.DB.App.Password)
}
