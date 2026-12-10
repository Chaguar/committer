/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package testdb

import (
	"context"
	"crypto/mldsa"
	"crypto/tls"
	"testing"
	"time"

	"github.com/Chaguar/common/tools/cryptogen"
	"github.com/Chaguar/common/utils/retry"
	docker "github.com/fsouza/go-dockerclient"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/statedb"
	"github.com/Chaguar/committer/utils/test"
)

const (
	// The cert auth method matches the role to the certificate fixture's common name.
	dbTLSClientRole = "test-tls-leaf"
	dbTLSCertRule   = "hostssl all " + dbTLSClientRole + " all cert"
	dbTLSRejectRule = "host all " + dbTLSClientRole + " all reject"
)

//nolint:paralleltest // Clear ambient pgx client credentials for the no-certificate case.
func TestVCDBMLDSAMutualTLS(t *testing.T) {
	for _, dbType := range []string{PostgresDBType, YugaDBType} {
		t.Run(dbType, func(t *testing.T) {
			checkVCDBMLDSAMutualTLS(t, dbType)
		})
	}
}

func checkVCDBMLDSAMutualTLS(t *testing.T, dbType string) {
	t.Helper()
	t.Setenv("PGSSLCERT", "")
	t.Setenv("PGSSLKEY", "")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// Step 1: Start a DB that requires a trusted ML-DSA client cert for the VC role.
	t.Log("Step 1: Start a DB with certificate authentication for the VC role")
	factory := test.NewCredentialsFactory(t, cryptogen.MLDSA65)
	server, _ := factory.CreateServerCredentials(t, connection.OneSideTLSMode, "db", "127.0.0.1")
	client, _ := factory.CreateClientCredentials(t, connection.MutualTLSMode)
	foreignCA := test.NewCredentialsFactory(t, cryptogen.MLDSA65)
	untrusted, _ := foreignCA.CreateClientCredentials(t, connection.MutualTLSMode)
	cfg := startCertAuthDB(ctx, t, dbType, server)
	admin, err := statedb.NewPool(ctx, cfg)
	require.NoError(t, err)
	defer admin.Close()
	_, err = admin.Exec(ctx, "CREATE ROLE \""+dbTLSClientRole+"\" LOGIN")
	require.NoError(t, err)
	cfg.Username = dbTLSClientRole
	cfg.Password = ""
	cfg.TLS.Mode = connection.MutualTLSMode
	cfg.TLS.CertPath = client.CertPath
	cfg.TLS.KeyPath = client.KeyPath
	cfg.Retry = &retry.Profile{MaxElapsedTime: new(2 * time.Second), InitialInterval: 250 * time.Millisecond}

	// Step 2: Verify both sides authenticated before running SQL as the VC role.
	t.Log("Step 2: Connect through the VC pool and verify the server key and client identity")
	t.Run("trusted", func(t *testing.T) {
		requireVerifiedDBClient(ctx, t, cfg)
	})

	// Step 3: Prove certificate authentication is required and checks the trust chain.
	t.Log("Step 3: Check that the DB rejects missing and untrusted client certificates")
	// Use one-way TLS to reach the server without a certificate; mtls rejects missing paths locally.
	noClientTLS := statedb.TLSConfig{Mode: connection.OneSideTLSMode, CACertPath: cfg.TLS.CACertPath}
	untrustedTLS := cfg.TLS
	untrustedTLS.CertPath = untrusted.CertPath
	untrustedTLS.KeyPath = untrusted.KeyPath
	for _, tc := range []struct {
		name      string
		tls       statedb.TLSConfig
		wantError string
	}{
		{name: "missing", tls: noClientTLS, wantError: "connection requires a valid client certificate"},
		{name: "untrusted", tls: untrustedTLS, wantError: "tls: unknown certificate authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt := *cfg
			attempt.TLS = tc.tls
			pool, poolErr := statedb.NewPool(ctx, &attempt)
			if pool != nil {
				defer pool.Close()
			}
			require.ErrorContains(t, poolErr, tc.wantError)
		})
	}
}

func startCertAuthDB(ctx context.Context, t *testing.T, dbType string, server connection.TLSConfig) *statedb.Config {
	t.Helper()
	node := &DatabaseContainer{
		Name:         test.DockerNamesPrefix + "_db_mtls_" + dbType + "_" + uuid.NewString()[:8],
		DatabaseType: dbType,
		Hostname:     "db",
	}
	port := postgresDBPort
	readiness := PostgresReadinesssOutput
	if dbType == YugaDBType {
		port = yugaDBPort
		readiness = YugabytedReadinessOutput
		configureYSQLCertAuth(node, server)
	} else {
		configurePostgresCertAuth(node, server)
	}
	node.PortBinds = map[docker.Port][]docker.PortBinding{
		docker.Port(port + "/tcp"): {{HostIP: "127.0.0.1", HostPort: freePort()}},
	}
	t.Cleanup(func() { node.StopAndRemoveContainer(t) })
	node.StartContainer(ctx, t)
	node.EnsureNodeReadinessByLogs(t, readiness)
	admin := NewConnection(dbType, node.GetHostMappedEndpoint(t))
	return &statedb.Config{
		Endpoints:      admin.Endpoints,
		Username:       admin.User,
		Password:       admin.Password,
		Database:       admin.User,
		MaxConnections: 1,
		Retry:          DefaultRetry,
		TLS: statedb.TLSConfig{
			Mode:       connection.OneSideTLSMode,
			CACertPath: server.CACertPaths[0],
		},
	}
}

func configureYSQLCertAuth(node *DatabaseContainer, server connection.TLSConfig) {
	// Configure the YSQL listener directly. Yugabyted's secure bootstrap also configures
	// other endpoints that are not part of the VC connection.
	node.TLSConfig = &server
	node.Entrypoint = []string{"bash", "-c"}
	node.Cmd = []string{"set -e; mkdir -p /yb-creds; cp /creds/* /yb-creds/; chmod 600 /yb-creds/node.db.key; " +
		"exec bin/yugabyted start --insecure --advertise_address db --background false --ui false --callhome false " +
		"--tserver_flags 'use_client_to_server_encryption=true,certs_for_client_dir=/yb-creds," +
		"allow_insecure_connections=true,ysql_hba_conf_csv={" + dbTLSCertRule + "," + dbTLSRejectRule +
		",host all all all trust}'"}
}

func configurePostgresCertAuth(node *DatabaseContainer, server connection.TLSConfig) {
	// Mount explicitly so the harness does not replace the entrypoint with its one-way TLS setup.
	node.Binds = []string{
		server.CACertPaths[0] + ":/creds/ca.crt",
		server.CertPath + ":/creds/server.crt",
		server.KeyPath + ":/creds/server.key",
	}
	node.Entrypoint = []string{"sh", "-c"}
	node.Cmd = []string{"set -e; mkdir -p /pg-creds; cp /creds/* /pg-creds/; " +
		"chown postgres:postgres /pg-creds/*; chmod 600 /pg-creds/server.key; " +
		"printf '%s\n' 'local all all trust' '" + dbTLSCertRule + "' '" + dbTLSRejectRule + "' " +
		"'host all all all scram-sha-256' > /pg-creds/hba.conf; " +
		"exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/pg-creds/server.crt " +
		"-c ssl_key_file=/pg-creds/server.key -c ssl_ca_file=/pg-creds/ca.crt -c hba_file=/pg-creds/hba.conf"}
}

func requireVerifiedDBClient(ctx context.Context, t *testing.T, cfg *statedb.Config) {
	t.Helper()
	pool, err := statedb.NewPool(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	tlsConn, ok := conn.Conn().PgConn().Conn().(*tls.Conn)
	require.True(t, ok)
	state := tlsConn.ConnectionState()
	require.Equal(t, uint16(tls.VersionTLS13), state.Version)
	require.NotEmpty(t, state.VerifiedChains)
	key, ok := state.PeerCertificates[0].PublicKey.(*mldsa.PublicKey)
	require.True(t, ok, "expected an ML-DSA server key")
	require.Equal(t, mldsa.MLDSA65(), key.Parameters())

	var user, clientDN string
	const query = "SELECT current_user, client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
	err = conn.QueryRow(ctx, query).Scan(&user, &clientDN)
	require.NoError(t, err)
	require.Equal(t, dbTLSClientRole, user)
	require.Contains(t, clientDN, "CN="+dbTLSClientRole)
}
