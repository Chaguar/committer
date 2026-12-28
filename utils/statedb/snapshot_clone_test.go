/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statedb

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/utils/retry"
	"github.com/jackc/pgerrcode"
	"github.com/stretchr/testify/require"
	"github.com/yugabyte/pgx/v5/pgconn"
	"github.com/yugabyte/pgx/v5/pgproto3"

	"github.com/Chaguar/committer/utils/connection"
)

func TestDeleteSnapshotCloneDropRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		codes        []string
		maxRetryTime *time.Duration
	}{
		{
			name:  "serialization failure is retried",
			codes: []string{pgerrcode.SerializationFailure, pgerrcode.InsufficientPrivilege},
		},
		{
			name:  "permission failure is not retried",
			codes: []string{pgerrcode.InsufficientPrivilege},
		},
		{
			name:         "retry budget is respected",
			codes:        []string{pgerrcode.SerializationFailure},
			maxRetryTime: new(time.Nanosecond),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			t.Cleanup(func() { _ = listener.Close() })
			require.NoError(t, listener.SetDeadline(deadline))
			addr, ok := listener.Addr().(*net.TCPAddr)
			require.True(t, ok)
			cfg := &Config{
				Username:  "test",
				Endpoints: []*connection.Endpoint{{Host: addr.IP.String(), Port: addr.Port}},
				Retry:     &retry.Profile{InitialInterval: time.Millisecond, MaxElapsedTime: tc.maxRetryTime},
			}
			result := make(chan error, 1)
			go func() {
				// Every attempt fails, so deletion must never reach the record update.
				result <- deleteSnapshotClone(ctx, cfg, nil, &committerpb.SnapshotState{
					TxRef:         committerpb.NewTxRef("snapshot-tx", 1, 0),
					Status:        committerpb.SnapshotState_ABORTED,
					CloneDatabase: "snapshot_clone",
				})
			}()
			for _, code := range tc.codes {
				conn, acceptErr := listener.AcceptTCP()
				require.NoError(t, acceptErr, "expected a DROP attempt returning %s", code)
				t.Cleanup(func() { _ = conn.Close() })
				require.NoError(t, conn.SetDeadline(deadline))
				respondToCloneDrop(t, conn, code)
			}
			// A further attempt cannot get the expected SQL error once the listener closes.
			require.NoError(t, listener.Close())
			var pgErr *pgconn.PgError
			require.ErrorAs(t, <-result, &pgErr)
			require.Equal(t, tc.codes[len(tc.codes)-1], pgErr.Code)
		})
	}
}

func respondToCloneDrop(t *testing.T, conn *net.TCPConn, code string) {
	t.Helper()
	backend := pgproto3.NewBackend(conn, conn)
	startup, err := backend.ReceiveStartupMessage()
	require.NoError(t, err)
	message, ok := startup.(*pgproto3.StartupMessage)
	require.True(t, ok)
	require.Equal(t, "postgres", message.Parameters["database"])
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	require.NoError(t, backend.Flush())
	query, err := backend.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.Query{String: `DROP DATABASE IF EXISTS "snapshot_clone"`}, query)
	backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: code, Message: "drop failed"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	require.NoError(t, backend.Flush())
}
