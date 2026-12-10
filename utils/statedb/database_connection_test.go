/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statedb

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/yugabyte/pgx/v5/pgxpool"

	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/connection"
)

func TestDataSourceName(t *testing.T) {
	t.Parallel()

	const dsnPrefix = "postgres://user:pass@localhost:5433/mydb?" //nolint:gosec // G101: fixture credentials.
	params := DataSourceNameParams{
		Username:        "user",
		Password:        "pass",
		Database:        "mydb",
		EndpointsString: "localhost:5433",
	}

	for _, tc := range []struct {
		name        string
		tls         TLSConfig
		loadBalance bool
		expectedDSN string
	}{
		{
			name:        "none TLS mode",
			tls:         TLSConfig{Mode: connection.NoneTLSMode},
			expectedDSN: dsnPrefix + "sslmode=disable",
		},
		{
			name:        "unmentioned TLS mode",
			tls:         TLSConfig{Mode: connection.UnmentionedTLSMode},
			expectedDSN: dsnPrefix + "sslmode=disable",
		},
		{
			name:        "one-side TLS mode",
			tls:         TLSConfig{Mode: connection.OneSideTLSMode, CACertPath: "/path/to/ca.pem"},
			expectedDSN: dsnPrefix + "sslmode=verify-full&sslrootcert=/path/to/ca.pem",
		},
		{
			name: "mutual TLS mode encodes credential paths and retains load balancing",
			tls: TLSConfig{
				Mode:       connection.MutualTLSMode,
				CACertPath: "/pki/ca & root.pem",
				CertPath:   "/pki/client#1.crt",
				KeyPath:    "/pki/client+1.key",
			},
			loadBalance: true,
			expectedDSN: dsnPrefix + "sslmode=verify-full" +
				"&sslrootcert=%2Fpki%2Fca+%26+root.pem&sslcert=%2Fpki%2Fclient%231.crt" +
				"&sslkey=%2Fpki%2Fclient%2B1.key&load_balance=true",
		},
		{
			name:        "load balance enabled",
			tls:         TLSConfig{Mode: connection.NoneTLSMode},
			loadBalance: true,
			expectedDSN: dsnPrefix + "sslmode=disable&load_balance=true",
		},
		{
			name:        "load balance disabled",
			tls:         TLSConfig{Mode: connection.NoneTLSMode},
			expectedDSN: dsnPrefix + "sslmode=disable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p := params
			p.TLS = tc.tls
			p.LoadBalance = tc.loadBalance

			dsn, err := DataSourceName(p)
			require.NoError(t, err)
			require.Equal(t, tc.expectedDSN, dsn)
		})
	}

	for _, tc := range []struct {
		name        string
		tls         TLSConfig
		expectedErr string
	}{
		{
			name:        "mutual TLS mode requires a CA certificate",
			tls:         TLSConfig{Mode: connection.MutualTLSMode},
			expectedErr: "database mutual TLS requires ca-cert-path",
		},
		{
			name:        "mutual TLS mode requires a client certificate",
			tls:         TLSConfig{Mode: connection.MutualTLSMode, CACertPath: "ca.pem", KeyPath: "client.key"},
			expectedErr: "database mutual TLS requires cert-path",
		},
		{
			name:        "mutual TLS mode requires a client key",
			tls:         TLSConfig{Mode: connection.MutualTLSMode, CACertPath: "ca.pem", CertPath: "client.crt"},
			expectedErr: "database mutual TLS requires key-path",
		},
		{
			name:        "unknown TLS mode returns error",
			tls:         TLSConfig{Mode: "bogus"},
			expectedErr: "unknown TLS mode",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p := params
			p.TLS = tc.tls

			_, err := DataSourceName(p)
			require.ErrorContains(t, err, tc.expectedErr)
		})
	}
}

func TestConfigureConnReadDeadline(t *testing.T) {
	t.Parallel()

	poolConfig, err := pgxpool.ParseConfig("postgres://user:pass@localhost:5433/mydb")
	require.NoError(t, err)

	ConfigureConnReadDeadline(poolConfig)

	assert.Equal(t, 30*time.Second, poolConfig.HealthCheckPeriod)
	assert.NotNil(t, poolConfig.ConnConfig.DialFunc)
}

func TestDeadlineConn(t *testing.T) {
	t.Parallel()

	t.Run("successful read resets deadline each time", func(t *testing.T) {
		t.Parallel()

		server, client := tcpPair(t)

		dc := &deadlineConn{Conn: client, readTimeout: 5 * time.Second}

		expected := []byte("hello")
		_, err := server.Write(expected)
		require.NoError(t, err)

		buf := make([]byte, len(expected))
		n, err := dc.Read(buf)
		require.NoError(t, err)
		assert.Equal(t, expected, buf[:n])
	})

	t.Run("read times out on stalled connection", func(t *testing.T) {
		t.Parallel()

		_, client := tcpPair(t)

		dc := &deadlineConn{Conn: client, readTimeout: 50 * time.Millisecond}

		buf := make([]byte, 64)
		_, err := dc.Read(buf)
		require.Error(t, err)

		var netErr net.Error
		require.ErrorAs(t, err, &netErr)
		assert.True(t, netErr.Timeout())
	})
}

// tcpPair creates a connected pair of TCP connections for testing.
func tcpPair(t *testing.T) (server, client net.Conn) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	accepted := channel.NewReaderWriter(t.Context(), make(chan net.Conn, 1))
	go func() {
		conn, errA := ln.Accept()
		if errA == nil {
			accepted.Write(conn)
		}
	}()

	client, err = net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	server, _ = accepted.Read()
	t.Cleanup(func() { _ = server.Close() })

	return server, client
}
