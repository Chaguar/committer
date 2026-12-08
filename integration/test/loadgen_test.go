/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import (
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"testing"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/integration/runner"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/monitoring"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
)

func TestLoadGenWithTLSModes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		serviceFlags int
	}{
		{
			name:         "orderer with committer",
			serviceFlags: runner.FullTxPathWithLoadGen,
		},
		{
			name:         "only orderer",
			serviceFlags: runner.LoadGenForOnlyOrderer | runner.Orderer,
		},
		{
			name:         "committer",
			serviceFlags: runner.CommitterTxPathWithLoadGen,
		},
		{
			name:         "coordinator",
			serviceFlags: runner.LoadGenForCoordinator | runner.Coordinator | runner.VC | runner.Verifier,
		},
		{
			name:         "VC",
			serviceFlags: runner.LoadGenForVCService | runner.VC,
		},
		{
			name:         "verifier",
			serviceFlags: runner.LoadGenForVerifier | runner.Verifier,
		},
		{
			name:         "verifier with distributed",
			serviceFlags: runner.LoadGenForVerifier | runner.LoadGenForDistributedLoadGen | runner.Verifier,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, mode := range test.ServerModes {
				t.Run(fmt.Sprintf("tls-mode:%s", mode), func(t *testing.T) {
					t.Parallel()
					checkLoadGenWithTLSMode(t, tc.serviceFlags, &runner.Config{TLSMode: mode})
				})
			}
			if tc.serviceFlags == runner.CommitterTxPathWithLoadGen {
				for _, mode := range []string{connection.OneSideTLSMode, connection.MutualTLSMode} {
					t.Run(fmt.Sprintf("tls-mode:%s-mldsa65", mode), func(t *testing.T) {
						t.Parallel()
						checkLoadGenWithTLSMode(t, tc.serviceFlags, &runner.Config{
							TLSMode: mode, SignatureScheme: signature.Mldsa,
						})
					})
				}
			}
		})
	}
}

func TestLoadGenCommitterWithLimit(t *testing.T) {
	t.Parallel()
	c := runner.NewRuntime(t, &runner.Config{
		BlockTimeout: 2 * time.Second,
		BlockSize:    500,
	})
	c.SystemConfig.LoadGenBlockLimit = 4
	c.Start(t, runner.CommitterTxPathWithLoadGen)

	expectedTXs := 500*3 + 2 // +2 for config and namespace TXs
	ctx := t.Context()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		count := c.CountStatus(ctx, ct, committerpb.Status_COMMITTED)
		require.GreaterOrEqual(ct, count, expectedTXs)
	}, 90*time.Second, 1*time.Second)
	require.Zero(t, c.CountAlternateStatus(t, committerpb.Status_COMMITTED))

	count := c.CountStatus(ctx, t, committerpb.Status_COMMITTED)
	require.Equal(t, expectedTXs, count)
}

func checkLoadGenWithTLSMode(t *testing.T, serviceFlags int, cfg *runner.Config) {
	t.Helper()
	cfg.NumVerifiers = 2
	cfg.NumVCService = 2
	cfg.BlockTimeout = 2 * time.Second
	cfg.BlockSize = 100
	c := runner.NewRuntime(t, cfg)
	if cfg.SignatureScheme == signature.Mldsa {
		requireMLDSA65TLSCredentials(t, c)
	}
	c.Start(t, serviceFlags)

	metricsCreds, err := connection.NewClientTLSCredentials(c.SystemConfig.ClientTLS)
	require.NoError(t, err)
	metricsClientTLSConfig, err := metricsCreds.CreateClientTLSConfig()
	require.NoError(t, err)

	metricsURL, err := monitoring.MakeMetricsURL(
		c.SystemConfig.Services.LoadGen.HTTPEndpoint.Address(), &c.SystemConfig.ClientTLS,
	)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		count := test.GetCounterOrGaugeValueFromURL(ct, test.GetMetricValueParameters{
			URL:        metricsURL,
			MetricName: "loadgen_transaction_committed_total",
			TLSConfig:  metricsClientTLSConfig,
		})
		require.Greater(ct, count, 500)
	}, 300*time.Second, 1*time.Second)
}

func requireMLDSA65TLSCredentials(t *testing.T, c *runner.CommitterRuntime) {
	t.Helper()
	services := c.SystemConfig.Services
	requireMLDSA65TLSKey(t, services.Sidecar.GrpcTLS)
	requireMLDSA65TLSKey(t, services.Coordinator.GrpcTLS)
	for _, svc := range services.Verifier {
		requireMLDSA65TLSKey(t, svc.GrpcTLS)
	}
	for _, svc := range services.VCService {
		requireMLDSA65TLSKey(t, svc.GrpcTLS)
	}
	if c.Config.TLSMode == connection.MutualTLSMode {
		requireMLDSA65TLSKey(t, c.SystemConfig.ClientTLS)
	}
}

func requireMLDSA65TLSKey(t *testing.T, cfg connection.TLSConfig) {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(cfg.CertPath, cfg.KeyPath)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	require.NoError(t, err)
	requireMLDSA65Key(t, leaf)
}

func requireMLDSA65Key(t *testing.T, cert *x509.Certificate) {
	t.Helper()
	key, ok := cert.PublicKey.(*mldsa.PublicKey)
	require.Truef(t, ok, "%s: expected ML-DSA key, got %T", cert.Subject.CommonName, cert.PublicKey)
	require.Equal(t, mldsa.MLDSA65(), key.Parameters(), cert.Subject.CommonName)
}
