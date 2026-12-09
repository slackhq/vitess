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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// snakeKeepDroppableFloor mirrors the loadshed package's floor: Snake never
// sheds the last four droppable waiters.
const snakeKeepDroppableFloor = 4

type consolidatorShedTest struct {
	t       *testing.T
	tsv     *TabletServer
	held    func()
	results chan consolidatorShedOutcome
	started int
}

type consolidatorShedOutcome struct {
	sql string
	err error
}

// newConsolidatorShedTest starts a tablet server with the consolidator on, a
// one-connection OLTP read pool whose only connection is held, and Snake in
// shadow mode. Shadow mode queues like enabled mode but never sheds, so tests
// can register every follower with its leader before enabling shedding.
func newConsolidatorShedTest(t *testing.T, sqls ...string) *consolidatorShedTest {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)
	result := &sqltypes.Result{
		Fields: getTestTableFields(),
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt32(1), sqltypes.NewInt32(100), sqltypes.NewInt32(200)}},
	}
	for _, sql := range sqls {
		db.AddQuery(sql+" limit 10001", result)
	}

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, enableConsolidator, db)
	t.Cleanup(tsv.StopService)
	require.NoError(t, tsv.qe.conns.SetCapacity(ctx, 1))
	cfg := &tsv.config.LoadshedOltpRead
	require.NoError(t, cfg.SetTarget(10*time.Millisecond))
	require.NoError(t, cfg.SetIntervalRatio(10))
	require.NoError(t, cfg.SetMode(string(tabletenv.LoadshedModeShadow)))

	conn, err := tsv.qe.conns.Get(ctx, nil)
	require.NoError(t, err)
	released := false
	held := func() {
		if !released {
			released = true
			conn.Recycle()
		}
	}
	t.Cleanup(held)

	return &consolidatorShedTest{
		t:       t,
		tsv:     tsv,
		held:    held,
		results: make(chan consolidatorShedOutcome, 1000),
	}
}

func (c *consolidatorShedTest) execute(sql string) {
	c.started++
	target := &querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	go func() {
		_, err := c.tsv.Execute(context.Background(), target, sql, nil, 0, 0, nil)
		c.results <- consolidatorShedOutcome{sql: sql, err: err}
	}()
}

// startLeader starts a query and waits until it is queued for a connection.
func (c *consolidatorShedTest) startLeader(sql string) {
	queued := c.tsv.qe.conns.WaitersQueued()
	c.execute(sql)
	require.Eventually(c.t, func() bool { return c.tsv.qe.conns.WaitersQueued() == queued+1 }, 5*time.Second, time.Millisecond)
}

// startFollowers starts n consolidated followers of the queued leader for sql,
// one at a time, waiting until each has registered with it: a follower
// registers with its leader before the consolidator records it as
// consolidated. Starting them one at a time keeps the record count exact,
// since concurrent first records of a query can overwrite each other.
func (c *consolidatorShedTest) startFollowers(sql string, n int) {
	for range n {
		want := c.consolidated() + 1
		c.execute(sql)
		require.Eventually(c.t, func() bool { return c.consolidated() == want }, 5*time.Second, time.Millisecond)
	}
}

func (c *consolidatorShedTest) consolidated() int64 {
	var n int64
	for _, item := range c.tsv.qe.consolidator.Items() {
		n += item.Count
	}
	return n
}

func (c *consolidatorShedTest) enableShedding() {
	require.NoError(c.t, c.tsv.config.LoadshedOltpRead.SetMode(string(tabletenv.LoadshedModeEnabled)))
}

// collectShed waits for at least want load-shed errors and then for several
// drop intervals without another result, and returns the failed queries by
// SQL. Every query is still waiting on the held connection, so any result
// before release must be a load-shed error.
func (c *consolidatorShedTest) collectShed(want int) map[string]int {
	c.t.Helper()
	shed := map[string]int{}
	got := 0
	timeout := time.After(10 * time.Second)
	for {
		var quiet <-chan time.Time
		if got >= want {
			quiet = time.After(500 * time.Millisecond)
		}
		select {
		case r := <-c.results:
			require.Error(c.t, r.err, "query %q returned before the held connection was released", r.sql)
			require.Equal(c.t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(r.err))
			require.ErrorContains(c.t, r.err, "load shed")
			shed[r.sql]++
			got++
		case <-quiet:
			return shed
		case <-timeout:
			require.FailNow(c.t, "timed out waiting for load-shed errors", "got %d of %d: %v", got, want, shed)
		}
	}
}

// releaseAndRequireSuccess releases the held connection and requires every
// query that was not shed to succeed.
func (c *consolidatorShedTest) releaseAndRequireSuccess(shed int) {
	c.held()
	for range c.started - shed {
		select {
		case r := <-c.results:
			require.NoError(c.t, r.err, "query %q", r.sql)
		case <-time.After(10 * time.Second):
			require.FailNow(c.t, "timed out waiting for queued queries to finish")
		}
	}
}

func TestQueryExecutorConsolidatorShedsLeadersWithFollowersLast(t *testing.T) {
	const (
		hotKeys      = 2
		followersPer = 20
		others       = 8
	)
	hotSQL := func(i int) string { return fmt.Sprintf("select * from test_table where pk = %d", i) }
	otherSQL := func(i int) string { return fmt.Sprintf("select * from test_table where pk = %d", 1000+i) }
	var sqls []string
	for i := range hotKeys {
		sqls = append(sqls, hotSQL(i))
	}
	for i := range others {
		sqls = append(sqls, otherSQL(i))
	}
	c := newConsolidatorShedTest(t, sqls...)

	// The hot leaders are the oldest waiters at the same priority as the
	// other traffic, so they would be the first victims if fan-out were
	// ignored.
	for i := range hotKeys {
		c.startLeader(hotSQL(i))
	}
	for i := range hotKeys {
		c.startFollowers(hotSQL(i), followersPer)
	}
	baseErrors := c.tsv.stats.ErrorCounters.Counts()[vtrpcpb.Code_RESOURCE_EXHAUSTED.String()]
	baseFollowers := c.tsv.stats.SnakeOltpReadShedFollowersCount.Get()

	c.enableShedding()
	for i := range others {
		c.execute(otherSQL(i))
	}

	// Snake sheds the droppable backlog down to its floor, taking only the
	// waiters without followers.
	wantShed := hotKeys + others - snakeKeepDroppableFloor
	shed := c.collectShed(wantShed)
	clientErrors := 0
	for sql, n := range shed {
		assert.Contains(t, sqls[hotKeys:], sql, "a hot leader with followers was shed")
		clientErrors += n
	}
	t.Logf("%d sheds, %d client-visible errors (%.1f per shed)", len(shed), clientErrors, float64(clientErrors)/float64(len(shed)))
	assert.Len(t, shed, wantShed)
	assert.EqualValues(t, snakeKeepDroppableFloor, c.tsv.qe.conns.WaitersQueued())

	// One client-visible error per shed, not one per shed plus followers.
	assert.Equal(t, wantShed, clientErrors)
	assert.EqualValues(t, clientErrors, c.tsv.stats.ErrorCounters.Counts()[vtrpcpb.Code_RESOURCE_EXHAUSTED.String()]-baseErrors)
	assert.Zero(t, c.tsv.stats.SnakeOltpReadShedFollowersCount.Get()-baseFollowers)

	c.releaseAndRequireSuccess(clientErrors)
}

func TestQueryExecutorConsolidatorShedsLeadersWhenOnlyLeadersRemain(t *testing.T) {
	const (
		hotKeys      = 6
		followersPer = 5
	)
	hotSQL := func(i int) string { return fmt.Sprintf("select * from test_table where pk = %d", i) }
	var sqls []string
	for i := range hotKeys {
		sqls = append(sqls, hotSQL(i))
	}
	c := newConsolidatorShedTest(t, sqls...)

	for i := range hotKeys {
		c.startLeader(hotSQL(i))
	}
	for i := range hotKeys {
		c.startFollowers(hotSQL(i), followersPer)
	}
	baseFollowers := c.tsv.stats.SnakeOltpReadShedFollowersCount.Get()

	c.enableShedding()
	// An undroppable waiter starts the shedding episode without adding a
	// droppable request.
	trigger := make(chan error, 1)
	go func() {
		conn, err := c.tsv.qe.conns.Get(context.Background(), nil)
		if err == nil {
			conn.Recycle()
		}
		trigger <- err
	}()

	// Leaders are still shed, down to the floor, once nothing else is
	// droppable; each one fails its followers too.
	wantLeadersShed := hotKeys - snakeKeepDroppableFloor
	shed := c.collectShed(wantLeadersShed * (1 + followersPer))
	assert.Len(t, shed, wantLeadersShed)
	clientErrors := 0
	for sql, n := range shed {
		assert.Equal(t, 1+followersPer, n, "query %q", sql)
		clientErrors += n
	}
	assert.EqualValues(t, wantLeadersShed*followersPer, c.tsv.stats.SnakeOltpReadShedFollowersCount.Get()-baseFollowers)

	c.releaseAndRequireSuccess(clientErrors)
	require.NoError(t, <-trigger)
}
