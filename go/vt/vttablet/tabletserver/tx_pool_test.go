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

package tabletserver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/dbconfigs"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletconn"

	"vitess.io/vitess/go/vt/vttablet/tabletserver/tx"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

func TestTxPoolExecuteCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, txPool, _, closer := setup(t)
	defer closer()

	sql := "select 'this is a query'"
	// begin a transaction and then return the connection
	conn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)

	id := conn.ReservedID()
	conn.Unlock()

	// get the connection and execute a query on it
	conn2, err := txPool.GetAndLock(id, "")
	require.NoError(t, err)
	_, _ = conn2.Exec(ctx, sql, 1, true)
	conn2.Unlock()

	// get the connection again and now commit it
	conn3, err := txPool.GetAndLock(id, "")
	require.NoError(t, err)

	_, err = txPool.Commit(ctx, conn3)
	require.NoError(t, err)

	// try committing again. this should fail
	_, err = txPool.Commit(ctx, conn)
	require.EqualError(t, err, "not in a transaction")

	// wrap everything up and assert
	requireLogs(t, db.QueryLog(), "begin", sql, "commit")
	conn3.Release(tx.TxCommit)
}

func TestTxPoolExecuteRollback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, closer := setup(t)
	defer closer()

	conn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	defer conn.Release(tx.TxRollback)

	err = txPool.Rollback(ctx, conn)
	require.NoError(t, err)

	// try rolling back again, this should be no-op.
	err = txPool.Rollback(ctx, conn)
	require.NoError(t, err, "not in a transaction")

	requireLogs(t, db.QueryLog(), "begin", "rollback")
}

func TestTxPoolExecuteRollbackOnClosedConn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, closer := setup(t)
	defer closer()

	conn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	defer conn.Release(tx.TxRollback)

	conn.Close()

	// rollback should not be logged.
	err = txPool.Rollback(ctx, conn)
	require.NoError(t, err)

	requireLogs(t, db.QueryLog(), "begin")
}

func TestTxPoolRollbackNonBusy(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, closer := setup(t)
	defer closer()

	// start two transactions, and mark one of them as unused
	conn1, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn2, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn2.Unlock() // this marks conn2 as NonBusy

	// This should rollback only txid2.
	txPool.Shutdown(ctx)

	// committing tx1 should not be an issue
	_, err = txPool.Commit(ctx, conn1)
	require.NoError(t, err)

	// Trying to get back to conn2 should not work since the transaction has been rolled back
	_, err = txPool.GetAndLock(conn2.ReservedID(), "")
	require.Error(t, err)

	conn1.Release(tx.TxCommit)

	requireLogs(t, db.QueryLog(), "begin", "begin", "rollback", "commit")
}

func TestTxPoolTransactionIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, closer := setup(t)
	defer closer()

	c2, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{TransactionIsolation: querypb.ExecuteOptions_READ_COMMITTED}, false, 0, nil)
	require.NoError(t, err)
	c2.Release(tx.TxClose)

	requireLogs(t, db.QueryLog(), "begin")
}

func TestTxPoolAutocommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, closer := setup(t)
	defer closer()

	// Start a transaction with autocommit. This will ensure that the executor does not send begin/commit statements
	// to mysql.
	// This test is meaningful because if txPool.Begin were to send a BEGIN statement to the connection, it will fatal
	// because is not in the list of expected queries (i.e db.AddQuery hasn't been called).
	conn1, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{TransactionIsolation: querypb.ExecuteOptions_AUTOCOMMIT}, false, 0, nil)
	require.NoError(t, err)

	// run a query to see it in the query log
	query := "select 3"
	conn1.Exec(ctx, query, 1, false)

	_, err = txPool.Commit(ctx, conn1)
	require.NoError(t, err)
	conn1.Release(tx.TxCommit)

	// finally, we should only see the query + the initial collation set, no begin/commit
	requireLogs(t, db.QueryLog(), "select 3")
}

// TestTxPoolBeginWithPoolConnectionError_TransientErrno2006 tests the case
// where we see a transient errno 2006 e.g. because MySQL killed the
// db connection. DBConn.Exec() is going to reconnect and retry automatically
// due to this connection error and the BEGIN will succeed.
func TestTxPoolBeginWithPoolConnectionError_Errno2006_Transient(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool := primeTxPoolWithConnection(t, ctx)
	defer db.Close()
	defer txPool.Close()

	// Close the connection on the server side.
	db.CloseAllConnections()
	err := db.WaitForClose(2 * time.Second)
	require.NoError(t, err)

	txConn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err, "Begin should have succeeded after the retry in DBConn.Exec()")
	txConn.Release(tx.TxCommit)
}

// primeTxPoolWithConnection is a helper function. It reconstructs the
// scenario where future transactions are going to reuse an open db connection.
func primeTxPoolWithConnection(t *testing.T, ctx context.Context) (*fakesqldb.DB, *TxPool) {
	t.Helper()
	db := fakesqldb.New(t)
	txPool, _ := newTxPool()
	// Set the capacity to 1 to ensure that the db connection is reused.
	err := txPool.scp.conns.SetCapacity(context.Background(), 1)
	require.NoError(t, err)
	params := dbconfigs.New(db.ConnParams())
	txPool.Open(params, params, params)

	// Run a query to trigger a database connection. That connection will be
	// reused by subsequent transactions.
	db.AddQuery("begin", &sqltypes.Result{})
	db.AddQuery("rollback", &sqltypes.Result{})
	txConn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	txConn.Release(tx.TxCommit)

	return db, txPool
}

func TestTxPoolBeginWithError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, limiter, closer := setup(t)
	defer closer()
	db.AddRejectedQuery("begin", errRejected)

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)
	_, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{}, false, 0, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error: rejected")
	require.Equal(t, vtrpcpb.Code_UNKNOWN, vterrors.Code(err), "wrong error code for Begin error")

	// Regression test for #6727: make sure the tx limiter is decremented if grabbing a connection
	// errors for whatever reason.
	require.Equal(t,
		[]fakeLimiterEntry{
			{
				immediate: im,
				effective: ef,
				isRelease: false,
			},
			{
				immediate: im,
				effective: ef,
				isRelease: true,
			},
		}, limiter.Actions())
}

func TestTxPoolCancelledContextError(t *testing.T) {
	// given
	db, txPool, _, closer := setup(t)
	defer closer()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// when
	_, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)

	// then
	require.Error(t, err)
	require.Contains(t, err.Error(), "transaction pool aborting request due to already expired context")
	require.Equal(t, vtrpcpb.Code_DEADLINE_EXCEEDED, vterrors.Code(err))
	require.Empty(t, db.QueryLog())
}

func TestTxPoolWaitTimeoutError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().TxPool.Timeout = time.Second
	// given
	db, txPool, _, closer := setupWithEnv(t, env)
	defer closer()

	// lock the only connection in the pool.
	conn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	defer conn.Unlock()

	// try locking one more connection.
	_, _, _, err = txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)

	// then
	require.Error(t, err)
	require.Contains(t, err.Error(), "transaction pool connection limit exceeded")
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err))

	requireLogs(t, db.QueryLog(), "begin")
	require.True(t, conn.TxProperties().LogToFile)
}

func TestTxPoolUnlabeledBeginUsesLoadshedTxDefaultPriority(t *testing.T) {
	env := newEnv("TxPoolUnlabeledBeginUsesLoadshedTxDefaultPriority")
	// Exempting unlabeled transactions from the tx throttler must not make
	// them undroppable.
	env.Config().TxThrottlerDefaultPriority = 0
	require.Equal(t, 100, env.Config().LoadshedTxDefaultPriority)
	waiters := queueUnlabeledBeginAheadOfDroppableBegins(t, env)

	// Snake sheds the highest priority number first, so the unlabeled Begin
	// at priority 100 is shed ahead of the priority-99 Begins.
	deadline := time.After(5 * time.Second)
	for {
		var result txBeginResult
		select {
		case result = <-waiters.results:
			waiters.pending--
		case <-deadline:
			t.Fatal("the unlabeled Begin was not shed")
		}
		require.ErrorIs(t, result.err, errTxPoolLoadShed)
		if result.unlabeled {
			break
		}
	}
	waiters.drain(t)
}

func TestTxPoolUnlabeledBeginUndroppableWithZeroLoadshedTxDefault(t *testing.T) {
	env := newEnv("TxPoolUnlabeledBeginUndroppableWithZeroLoadshedTxDefault")
	// The tx throttler default would make the unlabeled Begin droppable;
	// Snake must use --loadshed-tx-default-priority instead.
	require.Equal(t, 100, env.Config().TxThrottlerDefaultPriority)
	env.Config().LoadshedTxDefaultPriority = 0
	waiters := queueUnlabeledBeginAheadOfDroppableBegins(t, env)

	select {
	case result := <-waiters.results:
		waiters.pending--
		require.False(t, result.unlabeled, "the unlabeled Begin finished while the pool was saturated: %v", result.err)
		require.ErrorIs(t, result.err, errTxPoolLoadShed)
	case <-time.After(5 * time.Second):
		t.Fatal("no priority-99 Begin was shed")
	}

	for _, result := range waiters.drain(t) {
		if result.unlabeled {
			require.NoError(t, result.err)
		}
	}
}

type txBeginResult struct {
	unlabeled bool
	err       error
}

type txBeginWaiters struct {
	held    *StatefulConnection
	results chan txBeginResult
	pending int
}

// queueUnlabeledBeginAheadOfDroppableBegins holds the only connection of a
// transaction pool with load shedding enabled, queues a Begin without a
// priority, and then queues enough priority-99 Begins behind it for Snake to
// start shedding.
func queueUnlabeledBeginAheadOfDroppableBegins(t *testing.T, env tabletenv.Env) *txBeginWaiters {
	t.Helper()
	const droppableBegins = 6

	env.Config().TxPool.Size = 1
	require.NoError(t, env.Config().LoadshedTx.SetMode("enabled"))
	env.Config().LoadshedTx.SetTarget(5 * time.Millisecond)
	env.Config().LoadshedTx.SetInitialTarget(5 * time.Millisecond)
	env.Config().LoadshedTx.SetIntervalRatio(1)

	_, txPool, _, closer := setupWithEnv(t, env)
	t.Cleanup(closer)

	held, _, _, err := txPool.Begin(t.Context(), &querypb.ExecuteOptions{Priority: "0"}, false, 0, nil)
	require.NoError(t, err)
	t.Cleanup(func() { held.Release(tx.ConnRelease) })

	waiters := &txBeginWaiters{
		held:    held,
		results: make(chan txBeginResult, 1+droppableBegins),
	}
	begin := func(unlabeled bool, options *querypb.ExecuteOptions) {
		waiters.pending++
		go func() {
			conn, _, _, err := txPool.Begin(t.Context(), options, false, 0, nil)
			if conn != nil {
				conn.Release(tx.ConnRelease)
			}
			waiters.results <- txBeginResult{unlabeled: unlabeled, err: err}
		}()
	}

	begin(true, &querypb.ExecuteOptions{})
	require.Eventually(t, func() bool {
		return txPool.scp.conns.WaitersQueued() == 1
	}, time.Second, time.Millisecond)
	for range droppableBegins {
		begin(false, &querypb.ExecuteOptions{Priority: "99"})
	}
	return waiters
}

// drain releases the held connection and returns the results of the Begins
// that have not been received yet.
func (w *txBeginWaiters) drain(t *testing.T) []txBeginResult {
	t.Helper()
	w.held.Release(tx.ConnRelease)
	results := make([]txBeginResult, 0, w.pending)
	for ; w.pending > 0; w.pending-- {
		select {
		case result := <-w.results:
			results = append(results, result)
		case <-time.After(5 * time.Second):
			t.Fatalf("%d queued Begins did not finish", w.pending)
		}
	}
	return results
}

func TestTxPoolLoadShedPropagation(t *testing.T) {
	env := newEnv("TxPoolLoadShedPropagation")
	env.Config().TxPool.Size = 1
	require.NoError(t, env.Config().LoadshedTx.SetMode("enabled"))
	env.Config().LoadshedTx.SetTarget(5 * time.Millisecond)
	env.Config().LoadshedTx.SetInitialTarget(5 * time.Millisecond)
	env.Config().LoadshedTx.SetIntervalRatio(1)

	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()

	held, _, _, err := txPool.Begin(t.Context(), &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	defer held.Release(tx.ConnRelease)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	results := make(chan error, 6)
	for range 6 {
		go func() {
			conn, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
			if conn != nil {
				conn.Release(tx.ConnRelease)
			}
			results <- err
		}()
	}

	for range 6 {
		select {
		case err := <-results:
			if errors.Is(err, errTxPoolLoadShed) {
				cancel()
				tsv := &TabletServer{config: env.Config(), stats: env.Stats(), env: env.Environment()}
				converted := tsv.convertAndLogError(ctx, "begin", nil, err, nil)
				require.EqualError(t, converted, "dml load shed")
				decoded := tabletconn.ErrorFromGRPC(vterrors.ToGRPC(converted))
				require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(decoded))
				require.EqualError(t, decoded, "vttablet: rpc error: code = ResourceExhausted desc = dml load shed")
				require.True(t, vterrors.IsLoadShed(decoded))
				return
			}
		case <-ctx.Done():
			t.Fatal("transaction pool did not produce a load-shed rejection")
		}
	}
	t.Fatal("transaction pool did not propagate a load-shed rejection")
}

func TestTxPoolLocalRequestIsUndroppable(t *testing.T) {
	env := newEnv("TxPoolLocalRequestIsUndroppable")
	env.Config().TxPool.Size = 1
	require.NoError(t, env.Config().LoadshedTx.SetMode("enabled"))
	require.NoError(t, env.Config().LoadshedTx.SetTarget(time.Millisecond))
	require.NoError(t, env.Config().LoadshedTx.SetInitialTarget(time.Millisecond))
	require.NoError(t, env.Config().LoadshedTx.SetIntervalRatio(1))

	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()

	held, _, _, err := txPool.Begin(t.Context(), &querypb.ExecuteOptions{Priority: "0"}, false, 0, nil)
	require.NoError(t, err)

	type beginResult struct {
		conn *StatefulConnection
		err  error
	}
	results := make(chan beginResult, 1)
	go func() {
		conn, _, _, err := txPool.Begin(tabletenv.LocalContext(), &querypb.ExecuteOptions{}, false, 0, nil)
		results <- beginResult{conn: conn, err: err}
	}()

	require.Eventually(t, func() bool {
		return txPool.scp.conns.WaitersQueued() == 1
	}, time.Second, time.Millisecond)

	shed := make(chan struct{}, 1)
	for range 6 {
		go func() {
			conn, _, _, err := txPool.Begin(t.Context(), &querypb.ExecuteOptions{}, false, 0, nil)
			if conn != nil {
				conn.Release(tx.ConnRelease)
			}
			if errors.Is(err, errTxPoolLoadShed) {
				select {
				case shed <- struct{}{}:
				default:
				}
			}
		}()
	}
	require.Eventually(t, func() bool {
		return len(shed) != 0
	}, time.Second, time.Millisecond)
	assert.Empty(t, results)

	held.Release(tx.ConnRelease)
	result := <-results
	require.NoError(t, result.err)
	result.conn.Release(tx.ConnRelease)
}

func TestTxPoolRollbackFailIsPassedThrough(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sql := "alter table test_table add test_column int"
	db, txPool, _, closer := setup(t)
	defer closer()
	db.AddRejectedQuery("rollback", errRejected)

	conn1, _, _, err := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)

	_, err = conn1.Exec(ctx, sql, 1, true)
	require.NoError(t, err)

	// rollback is refused by the underlying db and the error is passed on
	err = txPool.Rollback(ctx, conn1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error: rejected")

	conn1.Unlock()
}

func TestTxPoolGetConnRecentlyRemovedTransaction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, txPool, _, _ := setup(t)
	defer db.Close()
	conn1, _, _, _ := txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	id := conn1.ReservedID()
	conn1.Unlock()
	txPool.Close()

	assertErrorMatch := func(id int64, reason string) {
		conn, err := txPool.GetAndLock(id, "for query")
		if err == nil { //
			conn.ReleaseString("fail")
			t.Errorf("expected to get an error")
			return
		}

		want := fmt.Sprintf("transaction %v: ended at .* \\(%v\\)", id, reason)
		require.Regexp(t, want, err.Error())
	}

	assertErrorMatch(id, "pool closed")

	txPool, _ = newTxPool()
	params := dbconfigs.New(db.ConnParams())
	txPool.Open(params, params, params)

	conn1, _, _, _ = txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	id = conn1.ReservedID()
	_, err := txPool.Commit(ctx, conn1)
	require.NoError(t, err)

	conn1.ReleaseString("transaction committed")

	assertErrorMatch(id, "transaction committed")

	env := txPool.env
	env.Config().SetTxTimeoutForWorkload(1*time.Millisecond, querypb.ExecuteOptions_OLTP)
	env.Config().SetTxTimeoutForWorkload(1*time.Millisecond, querypb.ExecuteOptions_OLAP)
	txPool, _ = newTxPoolWithEnv(env)
	txPool.Open(params, params, params)
	defer txPool.Close()

	conn1, _, _, err = txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err, "unable to start transaction: %v", err)
	conn1.Unlock()
	id = conn1.ReservedID()
	time.Sleep(20 * time.Millisecond)

	assertErrorMatch(id, "exceeded timeout: 1ms")
}

func TestTxPoolCloseKillsStrayTransactions(t *testing.T) {
	_, txPool, _, closer := setup(t)
	defer closer()

	startingStray := txPool.env.Stats().InternalErrors.Counts()["StrayTransactions"]

	// Start stray transaction.
	conn, _, _, err := txPool.Begin(context.Background(), &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn.Unlock()

	// Close kills stray transaction.
	txPool.Close()
	require.Equal(t, int64(1), txPool.env.Stats().InternalErrors.Counts()["StrayTransactions"]-startingStray)
	require.Equal(t, 0, txPool.scp.Capacity())
}

func TestTxTimeoutKillsTransactions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().Oltp.TxTimeout = time.Second
	_, txPool, limiter, closer := setupWithEnv(t, env)
	defer closer()
	startingKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start transaction.
	conn, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn.Unlock()

	// Let it time out and get killed by the tx killer.
	time.Sleep(1200 * time.Millisecond)

	// Verify that the tx killer ran.
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)

	// Regression test for #6727: make sure the tx limiter is decremented when the tx killer closes
	// a transaction.
	require.Equal(t,
		[]fakeLimiterEntry{
			{
				immediate: im,
				effective: ef,
				isRelease: false,
			},
			{
				immediate: im,
				effective: ef,
				isRelease: true,
			},
		}, limiter.Actions())
}

func TestTxTimeoutDoesNotKillShortLivedTransactions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().Oltp.TxTimeout = time.Second
	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()
	startingKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start transaction.
	conn, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn.Unlock()

	// Sleep for less than the tx timeout
	time.Sleep(800 * time.Millisecond)

	// Verify that the tx killer did not run.
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)
}

func TestTxTimeoutKillsOlapTransactions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().Oltp.TxTimeout = time.Second
	env.Config().Olap.TxTimeout = 2 * time.Second
	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()
	startingKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start transaction.
	conn, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{
		Workload: querypb.ExecuteOptions_OLAP,
	}, false, 0, nil)
	require.NoError(t, err)
	conn.Unlock()

	// After the OLTP timeout elapses, the tx should not have been killed.
	time.Sleep(1200 * time.Millisecond)
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)

	// After the OLAP timeout elapses, the tx should have been killed.
	time.Sleep(1000 * time.Millisecond)
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)
}

func TestTxTimeoutNotEnforcedForZeroLengthTimeouts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 2
	env.Config().Oltp.TxTimeout = 0
	env.Config().Olap.TxTimeout = 0
	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()
	startingKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start transactions.
	conn0, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	conn1, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{
		Workload: querypb.ExecuteOptions_OLAP,
	}, false, 0, nil)
	require.NoError(t, err)
	conn0.Unlock()
	conn1.Unlock()

	// Not really a great test, but we don't want to make unit tests take a
	// long time by using a long sleep. Probably a better approach would be to
	// either monkeypatch time.Now() or pass in a mock Clock to TxPool.
	time.Sleep(2000 * time.Millisecond)

	// OLTP tx is not killed.
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)
	// OLAP tx is not killed.
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingKills)
}

func TestTxTimeoutReservedConn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().Oltp.TxTimeout = time.Second
	env.Config().Olap.TxTimeout = 2 * time.Second
	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()
	startingRcKills := txPool.env.Stats().KillCounters.Counts()["ReservedConnection"]
	startingTxKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start OLAP transaction and return it to pool right away.
	conn0, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{
		Workload: querypb.ExecuteOptions_OLAP,
	}, false, 0, nil)
	require.NoError(t, err)
	// Taint the connection.
	conn0.Taint(ctxWithCallerID, nil)
	conn0.Unlock()

	// tx should not timeout after OLTP timeout.
	time.Sleep(1200 * time.Millisecond)
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["ReservedConnection"]-startingRcKills)
	require.Equal(t, int64(0), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingTxKills)

	// tx should timeout after OLAP timeout.
	time.Sleep(1000 * time.Millisecond)
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["ReservedConnection"]-startingRcKills)
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingTxKills)
}

func TestTxTimeoutReusedReservedConn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := newEnv("TabletServerTest")
	env.Config().TxPool.Size = 1
	env.Config().Oltp.TxTimeout = time.Second
	env.Config().Olap.TxTimeout = 2 * time.Second
	_, txPool, _, closer := setupWithEnv(t, env)
	defer closer()
	startingRcKills := txPool.env.Stats().KillCounters.Counts()["ReservedConnection"]
	startingTxKills := txPool.env.Stats().KillCounters.Counts()["Transactions"]

	im := &querypb.VTGateCallerID{
		Username: "user",
	}
	ef := &vtrpcpb.CallerID{
		Principal: "principle",
	}

	ctxWithCallerID := callerid.NewContext(ctx, ef, im)

	// Start OLAP transaction and return it to pool right away.
	conn0, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{
		Workload: querypb.ExecuteOptions_OLAP,
	}, false, 0, nil)
	require.NoError(t, err)
	// Taint the connection.
	conn0.Taint(ctxWithCallerID, nil)
	conn0.Unlock()

	// Reuse underlying connection in an OLTP transaction.
	conn1, _, _, err := txPool.Begin(ctxWithCallerID, &querypb.ExecuteOptions{}, false, conn0.ReservedID(), nil)
	require.NoError(t, err)
	require.Equal(t, conn1.ReservedID(), conn0.ReservedID())
	conn1.Unlock()

	// tx should timeout after OLTP timeout.
	time.Sleep(1200 * time.Millisecond)
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["ReservedConnection"]-startingRcKills)
	require.Equal(t, int64(1), txPool.env.Stats().KillCounters.Counts()["Transactions"]-startingTxKills)
}

func TestTxPoolBeginStatements(t *testing.T) {
	_, txPool, _, closer := setup(t)
	defer closer()

	testCases := []struct {
		txIsolationLevel querypb.ExecuteOptions_TransactionIsolation
		txAccessModes    []querypb.ExecuteOptions_TransactionAccessMode
		readOnly         bool

		expBeginSQL string
		expErr      string
	}{{
		txIsolationLevel: querypb.ExecuteOptions_DEFAULT,
		expBeginSQL:      "begin",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_DEFAULT,
		readOnly:         true,
		expBeginSQL:      "start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_READ_UNCOMMITTED,
		expBeginSQL:      "set transaction isolation level read uncommitted; begin",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_READ_UNCOMMITTED,
		readOnly:         true,
		expBeginSQL:      "set transaction isolation level read uncommitted; start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_READ_COMMITTED,
		expBeginSQL:      "set transaction isolation level read committed; begin",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_READ_COMMITTED,
		readOnly:         true,
		expBeginSQL:      "set transaction isolation level read committed; start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_REPEATABLE_READ,
		expBeginSQL:      "set transaction isolation level repeatable read; begin",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_REPEATABLE_READ,
		readOnly:         true,
		expBeginSQL:      "set transaction isolation level repeatable read; start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_SERIALIZABLE,
		expBeginSQL:      "set transaction isolation level serializable; begin",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_SERIALIZABLE,
		readOnly:         true,
		expBeginSQL:      "set transaction isolation level serializable; start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_CONSISTENT_SNAPSHOT_READ_ONLY,
		expBeginSQL:      "set transaction isolation level repeatable read; start transaction with consistent snapshot, read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_CONSISTENT_SNAPSHOT_READ_ONLY,
		readOnly:         true,
		expBeginSQL:      "set transaction isolation level repeatable read; start transaction with consistent snapshot, read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_AUTOCOMMIT,
		expBeginSQL:      "",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_AUTOCOMMIT,
		readOnly:         true,
		expBeginSQL:      "",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_DEFAULT,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_CONSISTENT_SNAPSHOT,
		},
		expBeginSQL: "start transaction with consistent snapshot",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_READ_COMMITTED,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_READ_ONLY,
		},
		expBeginSQL: "set transaction isolation level read committed; start transaction read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_REPEATABLE_READ,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_READ_WRITE,
		},
		expBeginSQL: "set transaction isolation level repeatable read; start transaction read write",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_SERIALIZABLE,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_CONSISTENT_SNAPSHOT,
			querypb.ExecuteOptions_READ_WRITE,
		},
		expBeginSQL: "set transaction isolation level serializable; start transaction with consistent snapshot, read write",
	}, {
		// read write access mode set when readOnly is true. This should fail.
		txIsolationLevel: querypb.ExecuteOptions_DEFAULT,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_CONSISTENT_SNAPSHOT,
			querypb.ExecuteOptions_READ_WRITE,
		},
		readOnly: true,
		expErr:   "cannot start read write transaction on a read only tablet",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_DEFAULT,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_CONSISTENT_SNAPSHOT,
			querypb.ExecuteOptions_READ_ONLY,
		},
		readOnly:    true,
		expBeginSQL: "start transaction with consistent snapshot, read only",
	}, {
		txIsolationLevel: querypb.ExecuteOptions_REPEATABLE_READ,
		txAccessModes: []querypb.ExecuteOptions_TransactionAccessMode{
			querypb.ExecuteOptions_CONSISTENT_SNAPSHOT,
		},
		readOnly:    true,
		expBeginSQL: "set transaction isolation level repeatable read; start transaction with consistent snapshot, read only",
	}}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%v:%v:readOnly:%v", tc.txIsolationLevel, tc.txAccessModes, tc.readOnly), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			options := &querypb.ExecuteOptions{
				TransactionIsolation:  tc.txIsolationLevel,
				TransactionAccessMode: tc.txAccessModes,
			}
			conn, beginSQL, _, err := txPool.Begin(ctx, options, tc.readOnly, 0, nil)
			if tc.expErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.expErr)
				require.Nil(t, conn)
				return
			}
			require.NoError(t, err)
			conn.Release(tx.ConnRelease)
			require.Equal(t, tc.expBeginSQL, beginSQL)
		})
	}
}

func newTxPool() (*TxPool, *fakeLimiter) {
	return newTxPoolWithEnv(newEnv("TabletServerTest"))
}

func newTxPoolWithEnv(env tabletenv.Env) (*TxPool, *fakeLimiter) {
	limiter := &fakeLimiter{}
	return NewTxPool(env, limiter), limiter
}

func newEnv(exporterName string) tabletenv.Env {
	cfg := tabletenv.NewDefaultConfig()
	cfg.TxPool.Size = 300
	cfg.Oltp.TxTimeout = 30 * time.Second
	cfg.TxPool.Timeout = 40 * time.Second
	cfg.OltpReadPool.IdleTimeout = 30 * time.Second
	cfg.OlapReadPool.IdleTimeout = 30 * time.Second
	cfg.TxPool.IdleTimeout = 30 * time.Second
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, exporterName)
	return env
}

type fakeLimiterEntry struct {
	immediate *querypb.VTGateCallerID
	effective *vtrpcpb.CallerID
	isRelease bool
}

type fakeLimiter struct {
	actions []fakeLimiterEntry
	mu      sync.Mutex
}

func (fl *fakeLimiter) Get(immediate *querypb.VTGateCallerID, effective *vtrpcpb.CallerID) bool {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	fl.actions = append(fl.actions, fakeLimiterEntry{
		immediate: immediate,
		effective: effective,
		isRelease: false,
	})
	return true
}

func (fl *fakeLimiter) Release(immediate *querypb.VTGateCallerID, effective *vtrpcpb.CallerID) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	fl.actions = append(fl.actions, fakeLimiterEntry{
		immediate: immediate,
		effective: effective,
		isRelease: true,
	})
}

func (fl *fakeLimiter) Actions() []fakeLimiterEntry {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	result := make([]fakeLimiterEntry, len(fl.actions))
	copy(result, fl.actions)
	return result
}

func setup(t *testing.T) (*fakesqldb.DB, *TxPool, *fakeLimiter, func()) {
	db := fakesqldb.New(t)
	db.AddQueryPattern(".*", &sqltypes.Result{})

	txPool, limiter := newTxPool()
	params := dbconfigs.New(db.ConnParams())
	txPool.Open(params, params, params)

	return db, txPool, limiter, func() {
		txPool.Close()
		db.Close()
	}
}

func setupWithEnv(t *testing.T, env tabletenv.Env) (*fakesqldb.DB, *TxPool, *fakeLimiter, func()) {
	db := fakesqldb.New(t)
	db.AddQueryPattern(".*", &sqltypes.Result{})

	txPool, limiter := newTxPoolWithEnv(env)
	params := dbconfigs.New(db.ConnParams())
	txPool.Open(params, params, params)

	return db, txPool, limiter, func() {
		txPool.Close()
		db.Close()
	}
}
