/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/utils/retry"
	"github.com/cockroachdb/errors"
	"github.com/jackc/pgerrcode"
	"github.com/stretchr/testify/require"
	"github.com/yugabyte/pgx/v5/pgconn"
	"github.com/yugabyte/pgx/v5/pgxpool"

	"github.com/Chaguar/committer/utils/statedb"
)

const (
	ns1 = "1"
	ns2 = "2"
)

func TestTablesAndMethods(t *testing.T) {
	t.Parallel()
	env := NewDatabaseTestEnv(t)
	env.populateData(t, []string{"a", "b"}, namespaceToWrites{}, nil, nil)

	expectedTables := []string{
		"metadata", "tx_status",
		"ns__meta", "ns__config", "ns__snapshot", "ns__checkpoint",
		"ns_a", "ns_b",
	}
	expectedMethodsPerNamespace := []string{"ins_ns_", "upd_ns_", "val_ns_"}
	expectedMethods := []string{"insert_tx_status"}
	for _, table := range expectedTables {
		if !strings.HasPrefix(table, "ns_") {
			continue
		}
		for _, method := range expectedMethodsPerNamespace {
			expectedMethods = append(expectedMethods, method+strings.TrimPrefix(table, "ns_"))
		}
	}

	tables := readTables(t, env.DB.pool)
	require.ElementsMatch(t, tables, expectedTables)
	methods := readMethods(t, env.DB.pool)
	require.ElementsMatch(t, methods, expectedMethods)
}

func TestLongNamespaceRoutinesAreIsolated(t *testing.T) {
	t.Parallel()
	// Step 1: Create two maximum-length namespaces.
	t.Log("Step 1: Create two maximum-length namespaces.")
	env := NewDatabaseTestEnv(t)
	prefix := strings.Repeat("a", 54)
	first, second := prefix+"x", prefix+"y"
	env.populateData(t, []string{first, second}, nil, nil, nil)

	// Step 2: Insert the same key into both namespaces with different values.
	t.Log("Step 2: Insert the same key into both namespaces with different values.")
	key := []byte("shared_key")
	inserts := namespaceToWrites{}
	inserts.getOrCreate(first).append(key, []byte("first"), 0)
	inserts.getOrCreate(second).append(key, []byte("second"), 0)
	commit(t, env, &statesToBeCommitted{newWrites: inserts})
	env.rowExists(t, first, *inserts[first])
	env.rowExists(t, second, *inserts[second])

	// Step 3: Update the key with different values and versions.
	t.Log("Step 3: Update the key with different values and versions.")
	updates := namespaceToWrites{}
	updates.getOrCreate(first).append(key, []byte("updated first"), 1)
	updates.getOrCreate(second).append(key, []byte("updated second"), 2)
	commit(t, env, &statesToBeCommitted{updateWrites: updates})
	env.rowExists(t, first, *updates[first])
	env.rowExists(t, second, *updates[second])

	// Step 4: Validate each version only against its own namespace.
	t.Log("Step 4: Validate each version only against its own namespace.")
	for _, tc := range []struct {
		nsID                  string
		version, otherVersion uint64
	}{
		{nsID: first, version: 1, otherVersion: 2},
		{nsID: second, version: 2, otherVersion: 1},
	} {
		matching := &reads{}
		matching.append(key, &tc.version)
		conflicts, err := env.DB.validateNamespaceReads(t.Context(), tc.nsID, matching)
		require.NoError(t, err)
		require.Empty(t, conflicts.keys, "namespace: %s", tc.nsID)

		mismatching := &reads{}
		mismatching.append(key, &tc.otherVersion)
		conflicts, err = env.DB.validateNamespaceReads(t.Context(), tc.nsID, mismatching)
		require.NoError(t, err)
		require.Equal(t, toComparableReads(mismatching), toComparableReads(conflicts), "namespace: %s", tc.nsID)
	}
}

func readTables(t *testing.T, querier *pgxpool.Pool) []string {
	t.Helper()
	rows, err := querier.Query(t.Context(), `
SELECT DISTINCT tablename
FROM pg_catalog.pg_tables
WHERE tablename NOT LIKE 'sql_%'
  AND tablename NOT LIKE 'pg_%';
`)
	require.NoError(t, err)
	t.Cleanup(rows.Close)

	var tables []string
	for rows.Next() {
		require.NoError(t, rows.Err())
		var tableName string
		require.NoError(t, rows.Scan(&tableName))
		t.Logf("table: %s", tableName)
		tables = append(tables, tableName)
	}
	return tables
}

func readMethods(t *testing.T, querier *pgxpool.Pool) []string {
	t.Helper()
	rows, err := querier.Query(t.Context(), `
SELECT proname, pg_get_function_identity_arguments(oid)
FROM pg_proc
WHERE pronamespace = 'public'::regnamespace
  AND proname NOT LIKE 'sql_%'
  AND proname NOT LIKE 'pg_%';
`)
	require.NoError(t, err)
	defer rows.Close()

	var methods []string
	for rows.Next() {
		require.NoError(t, rows.Err())
		var methodName string
		var methodVars string
		require.NoError(t, rows.Scan(&methodName, &methodVars))
		t.Logf("method: %-30s vars: %s", methodName, methodVars)
		methods = append(methods, methodName)
	}
	return methods
}

func TestValidateNamespaceReads(t *testing.T) {
	t.Parallel()
	env := NewDatabaseTestEnv(t)

	k1 := []byte("key1")
	k2 := []byte("key2")
	k3 := []byte("key3")
	k4 := []byte("key4")
	k5 := []byte("key5")
	k6 := []byte("key6")
	k7 := []byte("key7")
	k8 := []byte("key8")
	k9 := []byte("key9")

	env.populateData(
		t,
		[]string{ns1, ns2},
		namespaceToWrites{
			ns1: {
				keys:     [][]byte{k1, k2, k3},
				values:   [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")},
				versions: []uint64{0, 0, 0},
			},
			ns2: {
				keys:     [][]byte{k4, k5, k6},
				values:   [][]byte{[]byte("value4"), []byte("value5"), []byte("value6")},
				versions: []uint64{1, 1, 1},
			},
		},
		nil,
		nil,
	)

	tests := []struct {
		name                  string
		nsID                  string
		r                     *reads
		expectedReadConflicts *reads
	}{
		{
			name:                  "empty reads",
			nsID:                  ns1,
			r:                     &reads{},
			expectedReadConflicts: &reads{},
		},
		{
			name: "reads of only non-existing keys and all matching versions",
			nsID: ns1,
			r: &reads{
				keys:     [][]byte{k4, k5, k6},
				versions: []*uint64{nil, nil, nil},
			},
			expectedReadConflicts: &reads{},
		},
		{
			name: "reads of only non-existing keys and some mismatching versions",
			nsID: ns2,
			r: &reads{
				keys:     [][]byte{k7, k8, k9},
				versions: []*uint64{nil, new(uint64(0)), nil},
			},
			expectedReadConflicts: &reads{
				keys:     [][]byte{k8},
				versions: []*uint64{new(uint64(0))},
			},
		},
		{
			name: "reads of only non-existing keys and all mismatching versions",
			nsID: ns2,
			r: &reads{
				keys:     [][]byte{k7, k8, k9},
				versions: []*uint64{new(uint64(1)), new(uint64(0)), new(uint64(1))},
			},
			expectedReadConflicts: &reads{
				keys:     [][]byte{k7, k8, k9},
				versions: []*uint64{new(uint64(1)), new(uint64(0)), new(uint64(1))},
			},
		},
		{
			name: "reads of existing keys and all matching versions",
			nsID: ns1,
			r: &reads{
				keys:     [][]byte{k1, k2, k3},
				versions: []*uint64{new(uint64(0)), new(uint64(0)), new(uint64(0))},
			},
			expectedReadConflicts: &reads{},
		},
		{
			name: "reads of existing keys and some mismatching versions",
			nsID: ns1,
			r: &reads{
				keys:     [][]byte{k1, k2, k3},
				versions: []*uint64{new(uint64(1)), new(uint64(0)), new(uint64(1))},
			},
			expectedReadConflicts: &reads{
				keys:     [][]byte{k1, k3},
				versions: []*uint64{new(uint64(1)), new(uint64(1))},
			},
		},
		{
			name: "reads of existing keys and all mismatching versions",
			nsID: ns2,
			r: &reads{
				keys:     [][]byte{k4, k5, k6},
				versions: []*uint64{new(uint64(0)), new(uint64(0)), new(uint64(0))},
			},
			expectedReadConflicts: &reads{
				keys:     [][]byte{k4, k5, k6},
				versions: []*uint64{new(uint64(0)), new(uint64(0)), new(uint64(0))},
			},
		},
		{
			name: "reads of existing and non-existing keys and some mismatching versions",
			nsID: ns2,
			r: &reads{
				keys:     [][]byte{k4, k5, k6, k7, k8, k9},
				versions: []*uint64{new(uint64(1)), new(uint64(0)), new(uint64(1)), nil, new(uint64(0)), nil},
			},
			expectedReadConflicts: &reads{
				keys:     [][]byte{k5, k8},
				versions: []*uint64{new(uint64(0)), new(uint64(0))},
			},
		},
	}

	for _, test := range tests {
		tt := test
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			readConflicts, err := env.DB.validateNamespaceReads(t.Context(), tt.nsID, tt.r)
			require.NoError(t, err)
			require.ElementsMatch(t, toComparableReads(tt.expectedReadConflicts), toComparableReads(readConflicts))
		})
	}
}

// TestDBInit tests that the database is initialized with the correct namespaces and able to commit into them.
// This test sits in the vc package because it touches unexported internals (e.g. the database pool)
// and needs a real DB, which the utils/statedb tests do not start.
func TestDBInit(t *testing.T) {
	t.Parallel()
	env := NewDatabaseTestEnv(t)

	for _, tc := range []struct {
		name string
		nsID string
	}{
		{name: "meta namespace", nsID: committerpb.MetaNamespaceID},
		{name: "config namespace", nsID: committerpb.ConfigNamespaceID},
		{name: "snapshot namespace", nsID: committerpb.SnapshotNamespaceID},
		{name: "checkpoint namespace", nsID: committerpb.CheckpointNamespaceID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tableName := statedb.TableName(tc.nsID)
			keys := [][]byte{[]byte(txs[0]), []byte(txs[1]), []byte(txs[2]), []byte(txs[3])}
			ret := env.DB.pool.QueryRow(t.Context(), statedb.FmtNsID(insertNsStatesSQLTempl, tc.nsID), keys, keys)
			duplicates, err := readArrayResult[[]byte](ret)
			require.NoError(t, err)
			require.Empty(t, duplicates)

			// Validate default values
			r, err := env.DB.pool.Query(t.Context(), "select * from "+tableName+";")
			require.NoError(t, err)
			defer r.Close()
			for r.Next() {
				var key, value []byte
				var version uint64
				require.NoError(t, r.Scan(&key, &value, &version))
				require.NotNil(t, key)
				require.Equal(t, key, value)
				require.EqualValues(t, 0, version)
			}
		})
	}
}

func TestDBCommit(t *testing.T) {
	t.Parallel()
	dbEnv := NewDatabaseTestEnv(t)

	require.Equal(t, dbEnv.DBConf.Retry, dbEnv.DB.retryProfile)

	dbEnv.populateData(
		t,
		[]string{ns1, ns2},
		nil,
		nil,
		nil,
	)

	k1 := []byte("key1")
	k2 := []byte("key2")
	k3 := []byte("key3")
	k4 := []byte("key4")
	k5 := []byte("key5")
	k6 := []byte("key6")

	nsToWrites := namespaceToWrites{
		ns1: {
			keys:     [][]byte{k1, k2, k3},
			values:   [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")},
			versions: []uint64{0, 0, 0},
		},
		ns2: {
			keys:     [][]byte{k4, k5, k6},
			values:   [][]byte{[]byte("value4"), []byte("value5"), []byte("value6")},
			versions: []uint64{1, 1, 1},
		},
		committerpb.MetaNamespaceID: {
			keys:     [][]byte{[]byte("3"), []byte("4")},
			values:   [][]byte{[]byte("value7"), []byte("value8")},
			versions: []uint64{0, 0, 0},
		},
	}

	commit(t, dbEnv, &statesToBeCommitted{newWrites: nsToWrites})
	commit(t, dbEnv, &statesToBeCommitted{updateWrites: nsToWrites})
	dbEnv.rowExists(t, ns1, *nsToWrites[ns1])
	dbEnv.rowExists(t, ns2, *nsToWrites[ns2])
	dbEnv.rowExists(t, committerpb.MetaNamespaceID, *nsToWrites[committerpb.MetaNamespaceID])
	dbEnv.tableExists(t, "3")
	dbEnv.tableExists(t, "4")

	nsToWrites = namespaceToWrites{
		"3": {
			keys:     [][]byte{k1, k2},
			values:   [][]byte{[]byte("value1"), []byte("value2")},
			versions: []uint64{0, 0},
		},
		"4": {
			keys:     [][]byte{k4, k5},
			values:   [][]byte{[]byte("value4"), []byte("value5")},
			versions: []uint64{0, 0},
		},
	}

	commit(t, dbEnv, &statesToBeCommitted{newWrites: nsToWrites})
	dbEnv.rowExists(t, "3", *nsToWrites["3"])
	dbEnv.rowExists(t, "4", *nsToWrites["4"])
}

func TestNewDatabaseTabletsWithDetection(t *testing.T) {
	t.Parallel()
	env := NewDatabaseTestEnv(t)

	// Detect the actual DB type to know what to assert.
	actuallyYugabyte, err := statedb.IsYugabyteDB(t.Context(), env.DB.pool)
	require.NoError(t, err)

	env.DBConf.TablePreSplitTablets = 5

	db, err := newDatabase(t.Context(), env.DBConf, newVCServiceMetrics(&queues{}))
	require.NoError(t, err)
	t.Cleanup(db.close)

	expectedTablePreSplitTablets := env.DBConf.TablePreSplitTablets
	if !actuallyYugabyte {
		expectedTablePreSplitTablets = 0
	}
	require.Equal(t, expectedTablePreSplitTablets, db.tablePreSplitTablets)
}

func TestMarkNonRetryable(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		code         string
		nonRetryable bool
	}{
		{
			name:         "undefined table",
			code:         pgerrcode.UndefinedTable,
			nonRetryable: true,
		},
		{
			name:         "undefined function",
			code:         pgerrcode.UndefinedFunction,
			nonRetryable: true,
		},
		{
			name:         "undefined column",
			code:         pgerrcode.UndefinedColumn,
			nonRetryable: true,
		},
		{
			name:         "deadlock detected",
			code:         pgerrcode.DeadlockDetected,
			nonRetryable: false,
		},
		{
			name:         "serialization failure",
			code:         pgerrcode.SerializationFailure,
			nonRetryable: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pgErr := &pgconn.PgError{Code: tc.code}

			err := markNonRetryable(pgErr)

			require.Equal(t, tc.nonRetryable,
				errors.Is(err, retry.ErrNonRetryable))

			require.ErrorIs(t, err, pgErr)
		})
	}

	t.Run("nil error", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, markNonRetryable(nil))
	})

	t.Run("non-postgres error", func(t *testing.T) {
		t.Parallel()

		err := errors.New("unexpected error")
		require.Same(t, err, markNonRetryable(err))
	})
}

func TestNonRetryableQueries(t *testing.T) {
	t.Parallel()

	env := NewDatabaseTestEnv(t)

	env.DB.retryProfile = &retry.Profile{
		InitialInterval: time.Minute,
		MaxInterval:     time.Minute,
		MaxElapsedTime:  new(time.Duration(0)),
	}

	for _, tc := range []struct {
		name  string
		query string
		code  string
	}{
		{
			name:  "undefined table",
			query: "SELECT key, value FROM ns_nonexistent;",
			code:  pgerrcode.UndefinedTable,
		},
		{
			name:  "undefined function",
			query: "SELECT * FROM nonexistent_function();",
			code:  pgerrcode.UndefinedFunction,
		},
		{
			name:  "undefined column",
			query: "SELECT nonexistent_column FROM metadata;",
			code:  pgerrcode.UndefinedColumn,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			_, _, err := retryQueryAndReadTwoItems[[]byte, []byte](ctx, env.DB, tc.query)

			require.NoError(t, ctx.Err())
			require.ErrorIs(t, err, retry.ErrNonRetryable)

			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, tc.code, pgErr.Code)

			_, err = retryQueryAndReadArrayResult[int](ctx, env.DB, tc.query)

			require.NoError(t, ctx.Err())
			require.ErrorIs(t, err, retry.ErrNonRetryable)
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, tc.code, pgErr.Code)
		})
	}

	t.Run("missing metadata table", func(t *testing.T) {
		t.Parallel()

		env := NewDatabaseTestEnv(t)
		env.DB.retryProfile = &retry.Profile{
			InitialInterval: time.Minute,
			MaxInterval:     time.Minute,
			MaxElapsedTime:  new(time.Duration(0)),
		}

		_, err := env.DB.pool.Exec(
			t.Context(),
			"ALTER TABLE metadata RENAME TO metadata_backup;",
		)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		_, err = env.DB.getNextBlockNumberToCommit(ctx)

		require.NoError(t, ctx.Err())
		require.ErrorIs(t, err, retry.ErrNonRetryable)

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, pgerrcode.UndefinedTable, pgErr.Code)
	})

	t.Run("missing tx_status table", func(t *testing.T) {
		t.Parallel()

		env := NewDatabaseTestEnv(t)
		env.DB.retryProfile = &retry.Profile{
			InitialInterval: time.Minute,
			MaxInterval:     time.Minute,
			MaxElapsedTime:  new(time.Duration(0)),
		}

		_, err := env.DB.pool.Exec(
			t.Context(),
			"ALTER TABLE tx_status RENAME TO tx_status_backup;",
		)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		_, err = env.DB.readStatusWithHeight(ctx, [][]byte{[]byte("tx1")})

		require.NoError(t, ctx.Err())
		require.ErrorIs(t, err, retry.ErrNonRetryable)

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, pgerrcode.UndefinedTable, pgErr.Code)
	})
}

func commit(t *testing.T, dbEnv *DatabaseTestEnv, states *statesToBeCommitted) {
	t.Helper()
	require.NoError(t, retry.Execute(t.Context(), dbEnv.DBConf.Retry, func() error {
		_, err := dbEnv.DB.commit(t.Context(), states)
		return err
	}))
}

func toComparableReads(r *reads) []comparableRead {
	if r == nil || len(r.keys) == 0 {
		return nil
	}
	compReads := make([]comparableRead, len(r.keys))
	for i := range r.keys {
		compReads[i] = newCmpRead("", r.keys[i], r.versions[i])
	}
	return compReads
}
