/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package sidecar

import (
	"context"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/utils/retry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/mock"
	"github.com/Chaguar/committer/service/coordinator"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/test"
)

func TestSidecarCheckpointHoldOutlivesConnectionBudget(t *testing.T) {
	t.Parallel()
	const (
		holdInterval = 400 * time.Millisecond
		budget       = 750 * time.Millisecond
		holds        = 3
	)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Step 1: Let Coordinator record the genesis block before starting the HOLD scenario.
	t.Log("Step 1: Commit genesis and wait for Coordinator to expect block 1")
	vc, endpoint := startCheckpointTestCoordinator(t)
	orderer := mock.NewOrdererTestEnv(t, &mock.OrdererTestParameters{
		ChanID: "checkpoint-channel",
		OrdererConfig: &mock.OrdererConfig{
			BlockSize: 1, BlockTimeout: time.Minute, SendGenesisBlock: true,
		},
	})
	config := &Config{
		Committer: test.NewTLSClientConfig(test.InsecureTLSConfig, &endpoint),
		Ledger:    LedgerConfig{Path: t.TempDir()},
		Notification: NotificationServiceConfig{
			MaxTimeout: time.Minute, MaxActiveTxIDs: 10, MaxTxIDsPerRequest: 10, StreamWriteTimeout: time.Second,
		},
		LastCommittedBlockSetInterval: 50 * time.Millisecond,
		CheckpointHoldRetryInterval:   holdInterval,
		WaitingTxsLimit:               10,
		ChannelBufferSize:             10,
		Orderer:                       orderer.OrdererConnConfig,
	}
	config.Committer.Retry = &retry.Profile{
		InitialInterval: 10 * time.Millisecond,
		MaxInterval:     50 * time.Millisecond,
		MaxElapsedTime:  new(budget),
	}
	sidecar, err := New(config)
	require.NoError(t, err)
	test.RunServiceForTest(ctx, t, func(ctx context.Context) error {
		return connection.FilterStreamRPCError(sidecar.Run(ctx))
	}, sidecar.WaitForReady)
	ensureAtLeastHeight(t, sidecar.blockStore, 1)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		next, nextErr := vc.GetNextBlockNumberToCommit(ctx, nil)
		require.NoError(ct, nextErr)
		require.Equal(ct, uint64(1), next.GetNumber())
	}, 5*time.Second, 10*time.Millisecond)

	// Step 2: HOLD only this transaction at this position. Each feedback proves a resubmission.
	t.Log("Step 2: Hold the checkpoint across session restarts beyond the connection budget")
	builder := &workload.TxBuilder{ChannelID: orderer.ChanID}
	checkpoint := builder.MakeTx(&applicationpb.Tx{
		Namespaces: []*applicationpb.TxNamespace{{
			NsId: committerpb.CheckpointNamespaceID,
			ReadWrites: []*applicationpb.ReadWrite{{
				Key: servicepb.CheckpointKey(0), Value: make([]byte, 32),
			}},
		}},
		Endorsements: dummyEndorsements(1),
	})
	ref := committerpb.NewTxRef(checkpoint.Id, 1, 0)
	vc.HoldCheckpoint(ref, &servicepb.CheckpointFeedback{Signal: servicepb.CheckpointFeedback_HOLD, Ref: ref})
	block := workload.MapToOrdererBlock(ref.BlockNum, []*servicepb.LoadGenTx{checkpoint})
	require.NoError(t, orderer.Orderer.SubmitBlock(ctx, block))

	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.GreaterOrEqual(ct, test.GetIntMetricValue(ct, sidecar.metrics.checkpointHoldsTotal), holds)
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, uint64(1), sidecar.blockStore.GetBlockHeight(), "the held checkpoint must not be persisted")

	// Step 3: Release the HOLD; the next submission must persist the same checkpoint as committed.
	t.Log("Step 3: Release the HOLD and verify the checkpoint commits after another session restart")
	vc.ReleaseCheckpoint(ref)
	ensureAtLeastHeight(t, sidecar.blockStore, 2)
	persisted, err := sidecar.blockStore.store.RetrieveBlockByNumber(ref.BlockNum)
	require.NoError(t, err)
	require.Equal(t, [][]byte{checkpoint.SerializedEnvelope}, persisted.GetData().GetData())
	metadata := persisted.GetMetadata().GetMetadata()
	require.Greater(t, len(metadata), statusIdx)
	require.Equal(t, []byte{valid}, metadata[statusIdx])
	// The session metric counts teardown, even when the underlying gRPC connection is healthy.
	failures := sidecar.metrics.coordConnection.FailureTotal.WithLabelValues(sidecar.coordConn.CanonicalTarget())
	require.GreaterOrEqual(t, test.GetIntMetricValue(t, failures), holds)
}

func startCheckpointTestCoordinator(t *testing.T) (*mock.VcService, connection.Endpoint) {
	t.Helper()
	params := test.StartServerParameters{NumService: 1}
	_, verifiers := mock.StartMockVerifierService(t, params)
	vc, vcs := mock.StartMockVCService(t, params)
	service := coordinator.NewCoordinatorService(&coordinator.Config{
		Verifier:           *test.ServerToMultiClientConfig(test.InsecureTLSConfig, verifiers.Configs...),
		ValidatorCommitter: *test.ServerToMultiClientConfig(test.InsecureTLSConfig, vcs.Configs...),
		DependencyGraph: &coordinator.DependencyGraphConfig{
			NumOfLocalDepConstructors: 1, WaitingTxsLimit: 10, ChunkSize: 10,
		},
		ChannelBufferSizePerGoroutine: 10,
	})
	config := test.NewLocalHostServiceConfig(test.InsecureTLSConfig)
	test.RunServiceAndServeForTest(t.Context(), t, service, config)
	return vc, config.GRPC.Endpoint
}
