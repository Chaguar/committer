/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Chaguar/common/tools/cryptogen"
	"github.com/Chaguar/common/utils/retry"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/Chaguar/committer/utils/connection"
)

type (
	// CredentialsFactory issues test TLS certificates from a single CA.
	CredentialsFactory struct {
		ca     *cryptogen.CAParams
		caPath string
	}

	// ServerStarter is a function that starts the server,
	// and returns a RPCAttempt function for initiating a client connection and attempting an RPC call.
	// It receives the serverTLS config to configure the server, and the client TLS config to configure
	// the service internal clients if needed.
	ServerStarter func(t *testing.T, serverTLS, clientTLS connection.TLSConfig) RPCAttempt

	// RPCAttempt is a function returned by ServerStarter that contains the information
	// needed to start a client connection and attempt an RPC call.
	RPCAttempt func(ctx context.Context, t *testing.T, cfg connection.TLSConfig) error
)

const defaultHostName = "127.0.0.1"

// ServerModes is a list of server-side TLS modes used for testing.
var ServerModes = []string{connection.MutualTLSMode, connection.OneSideTLSMode, connection.NoneTLSMode}

// NewCredentialsFactory creates a CA that issues ECDSA TLS certificates.
func NewCredentialsFactory(t *testing.T) *CredentialsFactory {
	t.Helper()
	return NewCredentialsFactoryWithAlgorithm(t, cryptogen.ECDSA)
}

// NewCredentialsFactoryWithAlgorithm uses cryptogen.ECDSA or cryptogen.MLDSA65
// for both the CA and TLS leaf keys.
func NewCredentialsFactoryWithAlgorithm(t *testing.T, keyAlgorithm string) *CredentialsFactory {
	t.Helper()
	dir := t.TempDir()
	ca := &cryptogen.CAParams{Name: "test-tls-ca", KeyAlgorithm: keyAlgorithm}
	require.NoError(t, cryptogen.BuildCA(dir, ca))
	return &CredentialsFactory{
		ca:     ca,
		caPath: filepath.Join(dir, ca.Name+"-cert.pem"),
	}
}

// CreateServerCredentials issues a server certificate with the provided SANs.
func (scm *CredentialsFactory) CreateServerCredentials(
	t *testing.T,
	tlsMode string,
	san ...string,
) (connection.TLSConfig, string) {
	t.Helper()
	return scm.createCredentials(t, tlsMode, x509.ExtKeyUsageServerAuth, san)
}

// CreateClientCredentials issues a certificate for TLS client authentication.
func (scm *CredentialsFactory) CreateClientCredentials(t *testing.T, tlsMode string) (connection.TLSConfig, string) {
	t.Helper()
	return scm.createCredentials(t, tlsMode, x509.ExtKeyUsageClientAuth, nil)
}

func (scm *CredentialsFactory) createCredentials(
	t *testing.T, tlsMode string, usage x509.ExtKeyUsage, san []string,
) (connection.TLSConfig, string) {
	t.Helper()
	key, err := newTLSLeafKey(scm.ca.KeyAlgorithm)
	require.NoError(t, err)

	dir := t.TempDir()
	const name = "test-tls-leaf"
	_, err = scm.ca.SignCertificate(dir, name, cryptogen.SignCertParams{
		AlternateNames: san,
		KeyUsage:       x509.KeyUsageDigitalSignature,
		ExtKeyUsage:    []x509.ExtKeyUsage{usage},
		PublicKey:      key.Public(),
	})
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyPath := filepath.Join(dir, "private-key.pem")
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))

	return connection.TLSConfig{
		Mode:        tlsMode,
		KeyPath:     keyPath,
		CertPath:    filepath.Join(dir, name+"-cert.pem"),
		CACertPaths: []string{scm.caPath},
	}, dir
}

func newTLSLeafKey(keyAlgorithm string) (crypto.Signer, error) {
	switch keyAlgorithm {
	case cryptogen.ECDSA:
		return ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	case cryptogen.MLDSA65:
		return mldsa.GenerateKey(mldsa.MLDSA65())
	default:
		return nil, errors.Newf("unsupported test TLS key algorithm: %q", keyAlgorithm)
	}
}

/*
RunSecureConnectionTest starts a gRPC server with mTLS enabled and
tests client connections using various TLS configurations to verify that
the server correctly accepts or rejects connections based on the client's setup.
It runs a server instance of the service and returns a function
that starts a client with the required TLS mode, attempts an RPC call,
and returns the resulting error.
Server Mode | Client with mTLS | Client with server-side TLS | Client with no TLS
------------|------------------|-----------------------------|--------------------
mTLS        |      connect     |        can't connect        |     can't connect
TLS         |      connect     |           connect           |     can't connect
None        | can't connect    |        can't connect        |       connect.
*/
func RunSecureConnectionTest(t *testing.T, starter ServerStarter) {
	t.Helper()
	// create server and client credentials
	tlsMgr := NewCredentialsFactory(t)
	for _, tc := range []struct {
		serverMode string
		clientMode string
		shouldFail bool
	}{
		// Server MTLS mode test cases.
		{connection.MutualTLSMode, connection.MutualTLSMode, false},
		{connection.MutualTLSMode, connection.OneSideTLSMode, true},
		{connection.MutualTLSMode, connection.NoneTLSMode, true},
		// Server TLS mode test cases.
		{connection.OneSideTLSMode, connection.MutualTLSMode, false},
		{connection.OneSideTLSMode, connection.OneSideTLSMode, false},
		{connection.OneSideTLSMode, connection.NoneTLSMode, true},
		// Server unsecure mode test cases.
		{connection.NoneTLSMode, connection.MutualTLSMode, true},
		{connection.NoneTLSMode, connection.OneSideTLSMode, true},
		{connection.NoneTLSMode, connection.NoneTLSMode, false},
	} {
		// for each server secure mode, build the client's test cases.
		t.Run(fmt.Sprintf("server:%s client:%s", tc.serverMode, tc.clientMode), func(t *testing.T) {
			t.Parallel()
			// create server's tls config and start it according to the server tls mode.
			serverTLS, _ := tlsMgr.CreateServerCredentials(t, tc.serverMode, defaultHostName)
			internalClientTLS, _ := tlsMgr.CreateClientCredentials(t, tc.serverMode)
			rpcAttemptFunc := starter(t, serverTLS, internalClientTLS)

			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			t.Cleanup(cancel)

			clientTLS, _ := tlsMgr.CreateClientCredentials(t, tc.clientMode)
			err := rpcAttemptFunc(ctx, t, clientTLS)
			if tc.shouldFail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// CreateClientWithTLS creates and returns a typed gRPC client using the provided TLS configuration.
// It establishes a secure connection to the given endpoint
// and returns the generated client using the provided client creation proto function.
func CreateClientWithTLS[T any](
	t *testing.T,
	endpoint *connection.Endpoint,
	tlsCfg connection.TLSConfig,
	protoClient func(grpc.ClientConnInterface) T,
) T {
	t.Helper()
	conn := NewSecuredConnectionWithRetry(t, endpoint, tlsCfg, retry.Profile{
		// prevents secure connection tests from hanging until the context times out.
		MaxElapsedTime: new(3 * time.Second),
	})
	return protoClient(conn)
}

// CreateServerAndClientTLSConfig creates server and client TLS configurations given a TLS mode.
func CreateServerAndClientTLSConfig(t *testing.T, tlsMode string) (
	serverTLSConfig, clientTLSConfig connection.TLSConfig,
) {
	t.Helper()
	credsFactory := NewCredentialsFactory(t)
	serverTLSConfig, _ = credsFactory.CreateServerCredentials(t, tlsMode, defaultHostName)
	clientTLSConfig, _ = credsFactory.CreateClientCredentials(t, tlsMode)
	return serverTLSConfig, clientTLSConfig
}
