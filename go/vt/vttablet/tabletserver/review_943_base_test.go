//go:build review943base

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

// Regression test for slackhq/vitess#943 that compiles on slack-22.0 as well as on the PR:
//
//	go test -tags=review943base -count=1 -run=Review943 -v ./go/vt/vttablet/tabletserver/
//
// It passes on slack-22.0 and fails on the PR head. Snake is off in both runs.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/callerid"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

// Errors that exist today, unrelated to Snake, must reach the client unchanged.
func TestReview943_Bug_ExistingResourceExhaustedErrorsKeepCallerID(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", tabletenv.NewDefaultConfig(), memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	ctx = callerid.NewContext(ctx, nil, &querypb.VTGateCallerID{Username: "app_user"})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"control: INTERNAL", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "tablet error")},
		{"control: MySQL too many connections", sqlerror.NewSQLError(sqlerror.ERConCount, sqlerror.SSUnknownSQLState, "Too many connections")},
		{"transaction pool limit", vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "transaction pool connection limit exceeded")},
		{"consolidator waiter cap", vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "consolidator waiter cap (%d) exceeded", 1)},
		{"transaction throttled", vterrors.New(vtrpcpb.Code_RESOURCE_EXHAUSTED, "Transaction throttled")},
		{"pool timeout", vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "connection pool timed out")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tsv.convertAndLogError(ctx, "select * from test_table where id = :id", nil, tc.err, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "(CallerID: app_user)")
		})
	}
}
