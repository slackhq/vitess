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
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

func newDebugEnvTabletServer(t *testing.T) *TabletServer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	cfg := tabletenv.NewDefaultConfig()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	return NewTabletServer(ctx, vtenv.NewTestEnv(), "DebugEnvTest", cfg, memorytopo.NewServer(ctx, ""), &topodata.TabletAlias{}, srvTopoCounts)
}

func postVar(t *testing.T, tsv *TabletServer, name, value string) {
	t.Helper()
	w := postVarResponse(tsv, name, value)
	require.Equalf(t, http.StatusOK, w.Code, "POST %s=%s: %s", name, value, w.Body.String())
}

func postVarResponse(tsv *TabletServer, name, value string) *httptest.ResponseRecorder {
	form := url.Values{"varname": {name}, "value": {value}}
	r := httptest.NewRequest(http.MethodPost, "/debug/env", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	handlePost(tsv, w, r)
	return w
}

func TestDebugEnvConsolidatorResponseMemoryLimit(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)

	postVar(t, tsv, "ConsolidatorQueryTotalSize", "1024")
	assert.Equal(t, int64(1024), tsv.Config().ConsolidatorQueryTotalSize)
	assert.Equal(t, int64(1024), tsv.qe.ConsolidatorResponseMemoryLimit())

	postVar(t, tsv, "ConsolidatorQueryTotalSize", "0")
	assert.Equal(t, int64(0), tsv.Config().ConsolidatorQueryTotalSize)
	assert.Equal(t, int64(0), tsv.qe.ConsolidatorResponseMemoryLimit())

	vars := getVars(tsv)
	names := make(map[string]struct{}, len(vars))
	for _, v := range vars {
		names[v.Name] = struct{}{}
	}
	_, ok := names["ConsolidatorQueryTotalSize"]
	assert.True(t, ok, "getVars should list ConsolidatorQueryTotalSize")
}

func TestDebugEnvConsolidatorResponseMemoryLimitRejectsNegative(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	form := url.Values{"varname": {"ConsolidatorQueryTotalSize"}, "value": {"-1"}}
	r := httptest.NewRequest(http.MethodPost, "/debug/env", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()

	handlePost(tsv, w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestDebugEnvLoadshedParams(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)

	assert.Equal(t, tabletenv.LoadshedModeOff, tsv.Config().LoadshedOltpRead.ModeValue())
	assert.Equal(t, tabletenv.LoadshedModeOff, tsv.Config().LoadshedOlapRead.ModeValue())
	assert.Equal(t, tabletenv.LoadshedModeOff, tsv.Config().LoadshedTx.ModeValue())

	postVar(t, tsv, "LoadshedOltpReadMode", "shadow")
	assert.Equal(t, tabletenv.LoadshedModeShadow, tsv.Config().LoadshedOltpRead.ModeValue())

	postVar(t, tsv, "LoadshedTxMode", "enabled")
	assert.Equal(t, tabletenv.LoadshedModeEnabled, tsv.Config().LoadshedTx.ModeValue())

	postVar(t, tsv, "LoadshedOlapReadTarget", "9ms")
	assert.Equal(t, 9*time.Millisecond, tsv.Config().LoadshedOlapRead.TargetValue())

	postVar(t, tsv, "LoadshedOltpReadTarget", "7ms")
	assert.Equal(t, 7*time.Millisecond, tsv.Config().LoadshedOltpRead.TargetValue())

	postVar(t, tsv, "LoadshedOltpReadInitialTarget", "17ms")
	assert.Equal(t, 17*time.Millisecond, tsv.Config().LoadshedOltpRead.InitialTargetValue())

	postVar(t, tsv, "LoadshedTxIntervalRatio", "15")
	assert.Equal(t, 15.0, tsv.Config().LoadshedTx.IntervalRatioValue())
}

func TestDebugEnvLoadshedParamsRejectInvalidValues(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)

	for _, test := range []struct {
		name  string
		value string
	}{
		{name: "LoadshedOltpReadTarget", value: "0s"},
		{name: "LoadshedOlapReadInitialTarget", value: "-1ns"},
		{name: "LoadshedTxIntervalRatio", value: "NaN"},
	} {
		config := loadshedConfig(tsv, test.name)
		target := config.TargetValue()
		initialTarget := config.InitialTargetValue()
		intervalRatio := config.IntervalRatioValue()

		w := postVarResponse(tsv, test.name, test.value)

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Equal(t, target, config.TargetValue())
		assert.Equal(t, initialTarget, config.InitialTargetValue())
		assert.Equal(t, intervalRatio, config.IntervalRatioValue())
	}
}

func TestDebugEnvLoadshedParamsListed(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	vars := getVars(tsv)
	names := make(map[string]struct{}, len(vars))
	for _, variable := range vars {
		names[variable.Name] = struct{}{}
	}

	for _, want := range []string{
		"LoadshedOltpReadMode",
		"LoadshedOltpReadTarget",
		"LoadshedOltpReadInitialTarget",
		"LoadshedOltpReadIntervalRatio",
		"LoadshedOlapReadMode",
		"LoadshedOlapReadTarget",
		"LoadshedOlapReadInitialTarget",
		"LoadshedOlapReadIntervalRatio",
		"LoadshedTxMode",
		"LoadshedTxTarget",
		"LoadshedTxInitialTarget",
		"LoadshedTxIntervalRatio",
		"LoadshedOltpReadAdmissionMode",
		"LoadshedOltpReadAdmissionFixedTokens",
		"LoadshedOltpReadAdmissionLongLane",
		"LoadshedOltpReadAdmissionLongLaneMin",
		"LoadshedOltpReadAdmissionStallTimer",
		"LoadshedOltpReadAdmissionStallMultiple",
		"LoadshedOltpReadAdmissionEscapeBackstop",
	} {
		_, ok := names[want]
		assert.Truef(t, ok, "getVars should list %s", want)
	}
}

func TestDebugEnvOltpReadAdmission(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	pool := tsv.qe.conns

	assert.Equal(t, tabletenv.AdmissionModeOff, tsv.OltpReadAdmissionMode())
	assert.False(t, pool.AdmissionEnabled())

	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "4")
	assert.Equal(t, int64(4), pool.AdmissionTokenLimit())
	assert.Equal(t, 4, tsv.OltpReadAdmissionFixedTokens())

	postVar(t, tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	assert.True(t, pool.AdmissionEnabled())
	assert.Equal(t, tabletenv.AdmissionModeEnabled, tsv.OltpReadAdmissionMode())

	postVar(t, tsv, "LoadshedOltpReadAdmissionLongLane", "0")
	postVar(t, tsv, "LoadshedOltpReadAdmissionLongLaneMin", "3")
	assert.Equal(t, 0, tsv.OltpReadAdmissionLongLane())
	assert.Equal(t, 3, tsv.OltpReadAdmissionLongLaneMin())
	assert.Equal(t, int64(3), pool.AdmissionLongLaneLimit())

	postVar(t, tsv, "LoadshedOltpReadAdmissionLongLane", "2")
	assert.Equal(t, int64(max(3, 2*runtime.GOMAXPROCS(0))), pool.AdmissionLongLaneLimit())

	postVar(t, tsv, "LoadshedOltpReadAdmissionMode", "off")
	assert.False(t, pool.AdmissionEnabled())
	assert.Equal(t, tabletenv.AdmissionModeOff, tsv.OltpReadAdmissionMode())
}

func TestDebugEnvOltpReadAdmissionRejectsInvalidValues(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	pool := tsv.qe.conns

	// Enabling with no token limit is refused.
	w := postVarResponse(tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.False(t, pool.AdmissionEnabled())

	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "2")
	postVar(t, tsv, "LoadshedOltpReadAdmissionLongLaneMin", "5")
	longLane := pool.AdmissionLongLaneLimit()

	for _, test := range []struct {
		name  string
		value string
	}{
		{name: "LoadshedOltpReadAdmissionMode", value: "shadow"},
		{name: "LoadshedOltpReadAdmissionFixedTokens", value: "-1"},
		{name: "LoadshedOltpReadAdmissionFixedTokens", value: strconv.Itoa(tsv.Config().OltpReadPool.Size + 1)},
		{name: "LoadshedOltpReadAdmissionFixedTokens", value: "x"},
		{name: "LoadshedOltpReadAdmissionLongLane", value: "-1"},
		{name: "LoadshedOltpReadAdmissionLongLaneMin", value: "-1"},
		{name: "LoadshedOltpReadAdmissionLongLaneMin", value: "x"},
		{name: "LoadshedOltpReadAdmissionStallTimer", value: "true"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "0"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "-1"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "NaN"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "x"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "Inf"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "+Inf"},
		{name: "LoadshedOltpReadAdmissionStallMultiple", value: "1e400"},
		{name: "LoadshedOltpReadAdmissionEscapeBackstop", value: "-0.5"},
		{name: "LoadshedOltpReadAdmissionEscapeBackstop", value: "NaN"},
		{name: "LoadshedOltpReadAdmissionEscapeBackstop", value: "Inf"},
		{name: "LoadshedOltpReadAdmissionEscapeBackstop", value: "-Inf"},
		{name: "LoadshedOltpReadAdmissionEscapeBackstop", value: "x"},
	} {
		w := postVarResponse(tsv, test.name, test.value)
		assert.Equalf(t, http.StatusBadRequest, w.Code, "%s=%s", test.name, test.value)
		assert.False(t, pool.AdmissionEnabled())
		assert.Equal(t, int64(2), pool.AdmissionTokenLimit())
		assert.Equal(t, longLane, pool.AdmissionLongLaneLimit())
		assert.Equal(t, 5, tsv.OltpReadAdmissionLongLaneMin())
		assert.False(t, pool.AdmissionStallTimer())
		assert.Equal(t, 2.0, pool.AdmissionStallMultiple())
		assert.Equal(t, 4.0, pool.AdmissionEscapeBackstop())
		assert.Equal(t, 2.0, tsv.Config().LoadshedOltpReadAdmission.StallMultiple)
		assert.Equal(t, 4.0, tsv.Config().LoadshedOltpReadAdmission.EscapeBackstop)
	}
}

func TestDebugEnvOltpReadAdmissionStallTimer(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	pool := tsv.qe.conns
	cfg := &tsv.Config().LoadshedOltpReadAdmission

	assert.Equal(t, "off", tsv.OltpReadAdmissionStallTimer())
	assert.Equal(t, 2.0, tsv.OltpReadAdmissionStallMultiple())
	assert.Equal(t, 4.0, tsv.OltpReadAdmissionEscapeBackstop())

	postVar(t, tsv, "LoadshedOltpReadAdmissionStallTimer", "on")
	assert.True(t, pool.AdmissionStallTimer())
	assert.True(t, cfg.StallTimer)
	assert.Equal(t, "on", tsv.OltpReadAdmissionStallTimer())

	postVar(t, tsv, "LoadshedOltpReadAdmissionStallMultiple", "3.5")
	assert.Equal(t, 3.5, pool.AdmissionStallMultiple())
	assert.Equal(t, 3.5, cfg.StallMultiple)

	postVar(t, tsv, "LoadshedOltpReadAdmissionEscapeBackstop", "1.5")
	assert.Equal(t, 1.5, pool.AdmissionEscapeBackstop())
	assert.Equal(t, 1.5, cfg.EscapeBackstop)

	postVar(t, tsv, "LoadshedOltpReadAdmissionEscapeBackstop", "0")
	assert.Zero(t, pool.AdmissionEscapeBackstop())
	assert.Zero(t, cfg.EscapeBackstop)

	listed := make(map[string]string)
	for _, v := range getVars(tsv) {
		listed[v.Name] = v.Value
	}
	assert.Equal(t, "on", listed["LoadshedOltpReadAdmissionStallTimer"])
	assert.Equal(t, "3.5", listed["LoadshedOltpReadAdmissionStallMultiple"])
	assert.Equal(t, "0", listed["LoadshedOltpReadAdmissionEscapeBackstop"])

	postVar(t, tsv, "LoadshedOltpReadAdmissionStallTimer", "off")
	assert.False(t, pool.AdmissionStallTimer())
	assert.False(t, cfg.StallTimer)
}

func TestDebugEnvOltpReadAdmissionZeroTokens(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	pool := tsv.qe.conns
	cfg := &tsv.Config().LoadshedOltpReadAdmission

	// Zero tokens are allowed while admission is off.
	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "3")
	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "0")
	assert.Zero(t, pool.AdmissionTokenLimit())
	assert.Zero(t, cfg.FixedTokens)

	// Enabling with zero tokens is refused.
	w := postVarResponse(tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "admission fixed tokens must be > 0")
	assert.False(t, pool.AdmissionEnabled())
	assert.Equal(t, tabletenv.AdmissionModeOff, cfg.Mode)

	// Zero tokens are refused while admission is enabled.
	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "3")
	postVar(t, tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	w = postVarResponse(tsv, "LoadshedOltpReadAdmissionFixedTokens", "0")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "while admission is enabled")
	assert.Equal(t, int64(3), pool.AdmissionTokenLimit())
	assert.Equal(t, 3, cfg.FixedTokens)

	// Once admission is off again, zero tokens are allowed.
	postVar(t, tsv, "LoadshedOltpReadAdmissionMode", "off")
	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "0")
	assert.Zero(t, pool.AdmissionTokenLimit())
	assert.Zero(t, cfg.FixedTokens)

	w = postVarResponse(tsv, "LoadshedOltpReadAdmissionFixedTokens", "-1")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Zero(t, pool.AdmissionTokenLimit())
}

// The pool in these tests is closed, so FixedTokens is checked against the
// configured pool size, and enabling rechecks tokens set at startup.
func TestDebugEnvOltpReadAdmissionChecksTokensAgainstPoolSize(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	pool := tsv.qe.conns
	size := tsv.Config().OltpReadPool.Size
	require.Zero(t, pool.Capacity())

	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", strconv.Itoa(size))
	assert.Equal(t, size, tsv.Config().LoadshedOltpReadAdmission.FixedTokens)

	// Startup allows any token count while admission is off.
	pool.SetAdmissionTokenLimit(int64(size + 1))
	w := postVarResponse(tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.False(t, pool.AdmissionEnabled())

	postVar(t, tsv, "LoadshedOltpReadAdmissionFixedTokens", "3")
	postVar(t, tsv, "LoadshedOltpReadAdmissionMode", "enabled")
	assert.True(t, pool.AdmissionEnabled())
	assert.Equal(t, tabletenv.AdmissionModeEnabled, tsv.Config().LoadshedOltpReadAdmission.Mode)
}

// TestDebugEnvTopoCellInfoCacheTTL checks that TopoCellInfoCacheTTL changes the topo server's CellInfo cache
// TTL in place, so the throttler's inventory reads pick it up without a vttablet restart.
func TestDebugEnvTopoCellInfoCacheTTL(t *testing.T) {
	tsv := newDebugEnvTabletServer(t)
	require.Equal(t, time.Duration(0), tsv.topoServer.CellInfoCacheTTL(), "memorytopo servers start with the cache off")

	postVar(t, tsv, "TopoCellInfoCacheTTL", "30s")
	assert.Equal(t, 30*time.Second, tsv.topoServer.CellInfoCacheTTL())

	postVar(t, tsv, "TopoCellInfoCacheTTL", "0")
	assert.Equal(t, time.Duration(0), tsv.topoServer.CellInfoCacheTTL())

	var listed string
	for _, v := range getVars(tsv) {
		if v.Name == "TopoCellInfoCacheTTL" {
			listed = v.Value
		}
	}
	assert.Equal(t, "0s", listed, "getVars should list TopoCellInfoCacheTTL")

	form := url.Values{"varname": {"TopoCellInfoCacheTTL"}, "value": {"soon"}}
	r := httptest.NewRequest(http.MethodPost, "/debug/env", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	handlePost(tsv, w, r)
	assert.Equal(t, http.StatusBadRequest, w.Code, "a non-duration value is rejected")
	assert.Equal(t, time.Duration(0), tsv.topoServer.CellInfoCacheTTL(), "a rejected value leaves the TTL alone")
}
