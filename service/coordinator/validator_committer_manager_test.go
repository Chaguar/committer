/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/protoutil"
	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/mock"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/service/verifier/policy"
	"github.com/Chaguar/committer/utils"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
	"github.com/Chaguar/committer/utils/testapp"
	"github.com/Chaguar/committer/utils/testsig"
)

type vcMgrTestEnv struct {
	validatorCommitterManager *serviceManager
	inputTxs                  chan dependencygraph.TxNodeBatch
	outputTxs                 chan dependencygraph.TxNodeBatch
	outputTxsStatus           *txStatusQueue
	mockVcService             *mock.VcService
	mockVCGrpcServers         *test.Servers
	sigVerTestEnv             *svMgrTestEnv
	metrics                   *perfMetrics
}

func newVcMgrTestEnv(t *testing.T, numVCService int) *vcMgrTestEnv {
	t.Helper()
	vcs, servers := mock.StartMockVCService(t, test.StartServerParameters{NumService: numVCService})
	svEnv := newSvMgrTestEnv(t, 2)

	inputTxs := make(chan dependencygraph.TxNodeBatch, 10)
	outputTxs := make(chan dependencygraph.TxNodeBatch, 10)
	outputTxsStatus := newTxStatusQueue(10)

	metrics := newPerformanceMetrics(&channels{
		sigVerifierToVCServiceValidatedTxs: inputTxs,
		vcServiceToDepGraphValidatedTxs:    outputTxs,
		vcServiceToCoordinatorTxStatus:     outputTxsStatus,
	})
	vcm := newValidatorCommitterManager(serviceManagerParams{
		clientConfig:    test.ServerToMultiClientConfig(test.InsecureTLSConfig, servers.Configs...),
		incomingTxs:     inputTxs,
		outgoingTxs:     outputTxs,
		outgoingResults: outputTxsStatus,
		metrics:         metrics.vcs,
	}, svEnv.policyManager)

	test.RunServiceForTest(t.Context(), t, func(ctx context.Context) error {
		err := connection.FilterStreamRPCError(vcm.run(ctx))
		assert.NoError(t, err)
		return nil
	}, nil)
	// Waiting for all the connections ensures the manager created all the workers,
	// as newSvMgrTestEnv does for the verifiers.
	test.WaitForConnections(
		t, metrics.Provider, "coordinator_vcservice_connection_status", numVCService,
	)
	// The client marks a connection before the mock registers its stream,
	// so wait for the mock too, before a test submits to it directly.
	mock.RequireStreams(t, vcs, numVCService)

	return &vcMgrTestEnv{
		validatorCommitterManager: vcm,
		inputTxs:                  inputTxs,
		outputTxs:                 outputTxs,
		outputTxsStatus:           outputTxsStatus,
		mockVcService:             vcs,
		mockVCGrpcServers:         servers,
		sigVerTestEnv:             svEnv,
		metrics:                   metrics,
	}
}

func (e *vcMgrTestEnv) requireConnectionMetrics(
	t *testing.T,
	vcIndex, expectedConnStatus, expectedConnFailureTotal int,
) {
	t.Helper()
	conns := allActiveConnections(e.validatorCommitterManager)
	require.Less(t, vcIndex, len(conns))
	test.RequireConnectionMetrics(
		t, conns[vcIndex].CanonicalTarget(),
		e.metrics.vcs.connection,
		test.ExpectedConn{Status: expectedConnStatus, FailureTotal: expectedConnFailureTotal},
	)
}

func (e *vcMgrTestEnv) requireRetriedTxsTotal(t *testing.T, expectedRetriedTxsTotal int) {
	t.Helper()
	test.EventuallyIntMetric(
		t, expectedRetriedTxsTotal, e.metrics.vcs.retriedTotal,
		5*time.Second, 250*time.Millisecond,
	)
}

func TestValidatorCommitterManagerX(t *testing.T) {
	t.Parallel()

	ensureZeroWaitingTxs := func(env *vcMgrTestEnv) {
		for _, count := range allPendingTxCount(env.validatorCommitterManager) {
			require.Zero(t, count)
		}
	}

	t.Run("Send tx batch to use any vcservice and send a batch with larger size", func(t *testing.T) {
		t.Parallel()
		env := newVcMgrTestEnv(t, 2)
		txBatch, expectedTxsStatus := createInputTxsNodeForTest(t, 5, 0, 1)
		env.inputTxs <- txBatch

		outTxs := <-env.outputTxs
		require.ElementsMatch(t, txBatch, outTxs)

		outTxsStatus := env.readOutputTxsStatus(t)

		test.RequireProtoElementsMatch(t, servicepb.NewTxResults(expectedTxsStatus), outTxsStatus.TxResult)

		test.EventuallyIntMetric(
			t, 5, env.metrics.vcs.processedTotal,
			2*time.Second, 100*time.Millisecond,
		)

		totalBlocks := 3
		txPerBlock := 50
		txBatches := make(dependencygraph.TxNodeBatch, 0, totalBlocks*txPerBlock)
		expectedTxsStatus = make([]*committerpb.TxStatus, 0, totalBlocks*txPerBlock)

		for i := range totalBlocks {
			//nolint:gosec // int -> int64
			curTxBatch, txStatus := createInputTxsNodeForTest(t, txPerBlock, 1024*1024, uint64(i+2))
			txBatches = append(txBatches, curTxBatch...)
			expectedTxsStatus = append(expectedTxsStatus, txStatus...)
		}

		env.inputTxs <- txBatches

		// txBatch would be split into three parts, one per block.
		outTxs = <-env.outputTxs
		outTxs = append(outTxs, <-env.outputTxs...)
		outTxs = append(outTxs, <-env.outputTxs...)
		require.ElementsMatch(t, txBatches, outTxs)

		outTxsStatus = env.readOutputTxsStatus(t)
		status := env.readOutputTxsStatus(t)
		outTxsStatus.TxResult = append(outTxsStatus.TxResult, status.TxResult...)
		status = env.readOutputTxsStatus(t)
		outTxsStatus.TxResult = append(outTxsStatus.TxResult, status.TxResult...)
		test.RequireProtoElementsMatch(t, servicepb.NewTxResults(expectedTxsStatus), outTxsStatus.TxResult)

		test.EventuallyIntMetric(
			t, 5+totalBlocks*txPerBlock,
			env.metrics.vcs.processedTotal,
			2*time.Second, 100*time.Millisecond,
		)

		ensureZeroWaitingTxs(env)
	})

	t.Run("an empty batch is not sent to the vcservice", func(t *testing.T) {
		t.Parallel()
		env := newVcMgrTestEnv(t, 1)

		// A real batch first, so the empty batch below is observed on the plain send path rather
		// than on the first-batch path, which splits a batch by block.
		first, firstStatus := createInputTxsNodeForTest(t, 2, 0, 1)
		env.inputTxs <- first
		require.ElementsMatch(t, first, <-env.outputTxs)
		test.RequireProtoElementsMatch(t, servicepb.NewTxResults(firstStatus), env.readOutputTxsStatus(t).TxResult)
		require.Equal(t, uint32(1), env.mockVcService.NumBatchesReceived.Load())

		// An empty batch reaches the manager when every status in a verifier response was
		// untracked. It must not be marshalled and sent as an empty VcBatch.
		env.inputTxs <- dependencygraph.TxNodeBatch{}

		// A real batch behind it proves the empty one was skipped rather than merely delayed:
		// had it been sent, it would have been counted before this one.
		second, secondStatus := createInputTxsNodeForTest(t, 3, 0, 2)
		env.inputTxs <- second
		require.ElementsMatch(t, second, <-env.outputTxs)
		test.RequireProtoElementsMatch(t, servicepb.NewTxResults(secondStatus), env.readOutputTxsStatus(t).TxResult)

		require.Equal(t, uint32(2), env.mockVcService.NumBatchesReceived.Load())
		ensureZeroWaitingTxs(env)
	})

	t.Run("send batches to ensure all vcservices are used", func(t *testing.T) {
		t.Parallel()
		env := newVcMgrTestEnv(t, 2)

		txBatch1, expectedTxsStatus1 := createInputTxsNodeForTest(t, 5, 0, 2)
		txBatch2, expectedTxsStatus2 := createInputTxsNodeForTest(t, 5, 0, 3)

		require.Eventually(t, func() bool {
			env.inputTxs <- txBatch1
			env.inputTxs <- txBatch2

			outputTxBatch1 := <-env.outputTxs
			outputTxBatch2 := <-env.outputTxs

			outTxsStatus1 := env.readOutputTxsStatus(t)
			outTxsStatus2 := env.readOutputTxsStatus(t)

			require.ElementsMatch(
				t,
				append(txBatch1, txBatch2...),
				append(outputTxBatch1, outputTxBatch2...),
			)

			test.RequireProtoElementsMatch(
				t,
				servicepb.NewTxResults(append(expectedTxsStatus1, expectedTxsStatus2...)),
				append(outTxsStatus1.TxResult, outTxsStatus2.TxResult...),
			)

			return env.mockVcService.NumBatchesReceived.Load() != 0
		}, 4*time.Second, 100*time.Millisecond)
		ensureZeroWaitingTxs(env)
	})

	t.Run("namespace transaction should update signature verifier", func(t *testing.T) {
		t.Parallel()
		env := newVcMgrTestEnv(t, 2)
		verifierStreams := mock.RequireStreams(t, env.sigVerTestEnv.mockVerifier, 2)
		for _, mockSvService := range verifierStreams {
			require.Empty(t, *mockSvService.Updates.Load())
		}

		_, verificationKey := testsig.NewKeyPair(signature.Ecdsa)
		p := policy.MakeECDSAThresholdRuleNsPolicy(verificationKey)
		pBytes, err := proto.Marshal(p)
		require.NoError(t, err)

		configBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(t.TempDir(), &testcrypto.ConfigBlock{})
		require.NoError(t, err)

		txBatch := []*dependencygraph.TransactionNode{
			{
				VCTx: &servicepb.VcTx{
					Ref: committerpb.NewTxRef("create config", 100, 63),
					Namespaces: []*applicationpb.TxNamespace{{
						NsId: committerpb.ConfigNamespaceID,
						BlindWrites: []*applicationpb.Write{{
							Key:   []byte(committerpb.ConfigKey),
							Value: configBlock.Data.Data[0],
						}},
					}},
				},
			},
			{
				VCTx: &servicepb.VcTx{
					Ref: committerpb.NewTxRef("create ns 1", 100, 64),
					Namespaces: []*applicationpb.TxNamespace{{
						NsId: committerpb.MetaNamespaceID,
						ReadWrites: []*applicationpb.ReadWrite{{
							Key:   []byte("1"),
							Value: pBytes,
						}},
					}},
				},
			},
		}
		env.inputTxs <- txBatch

		outTxsStatus := env.readOutputTxsStatus(t)

		require.Len(t, outTxsStatus.TxResult, 2)
		expectedConfig := committerpb.NewTxStatus(committerpb.Status_COMMITTED, "create config", 100, 63)
		testapp.RequireStatus(t, expectedConfig, outTxsStatus.TxResult)
		expectedMeta := committerpb.NewTxStatus(committerpb.Status_COMMITTED, "create ns 1", 100, 64)
		testapp.RequireStatus(t, expectedMeta, outTxsStatus.TxResult)

		require.ElementsMatch(t, txBatch, <-env.outputTxs)

		expectedUpdate := &servicepb.VerifierUpdates{
			Config: &applicationpb.ConfigTransaction{
				Envelope: configBlock.Data.Data[0],
			},
			NamespacePolicies: &applicationpb.NamespacePolicies{
				Policies: []*applicationpb.PolicyItem{
					{
						Namespace: "1",
						Policy:    protoutil.MarshalOrPanic(p),
					},
				},
			},
		}
		update, _ := env.sigVerTestEnv.policyManager.getAll()
		requireUpdateEqual(t, expectedUpdate, update)
		ensureZeroWaitingTxs(env)
	})
}

func TestValidatorCommitterManagerDisconnectBeforeFirstResponse(t *testing.T) {
	t.Parallel()
	env := newVcMgrTestEnv(t, 1)
	env.requireConnectionMetrics(t, 0, connection.Connected, 0)

	// The mock has registered its stream but won't respond until it receives a batch.
	env.mockVCGrpcServers.ServersStop[0]()
	test.ReserveWhileServerDown(t, env.mockVCGrpcServers.Configs[0])
	env.requireConnectionMetrics(t, 0, connection.Disconnected, 1)
}

func TestValidatorCommitterManagerRecovery(t *testing.T) {
	t.Parallel()
	env := newVcMgrTestEnv(t, 1)
	env.mockVcService.MockFaultyNodeDropSize.Store(4)

	env.requireConnectionMetrics(t, 0, connection.Connected, 0)
	env.requireRetriedTxsTotal(t, 0)

	numTxs := 10
	txBatch, expectedTxsStatus := createInputTxsNodeForTest(t, numTxs, 0, 0)
	env.inputTxs <- txBatch

	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		pendingCounts := allPendingTxCount(env.validatorCommitterManager)
		require.NotEmpty(ct, pendingCounts)
		require.Equal(ct, numTxs-6, pendingCounts[0])
	}, 4*time.Second, 100*time.Millisecond)

	env.mockVCGrpcServers.ServersStop[0]()
	test.CheckServerStopped(t, env.mockVCGrpcServers.Configs[0].GRPC.Endpoint.Address())
	env.requireConnectionMetrics(t, 0, connection.Disconnected, 1)

	env.mockVcService.MockFaultyNodeDropSize.Store(0)
	env.mockVCGrpcServers = mock.StartMockVCServiceFromServerConfig(
		t,
		env.mockVcService,
		env.mockVCGrpcServers.Configs...,
	)
	env.requireConnectionMetrics(t, 0, connection.Connected, 1)
	env.requireRetriedTxsTotal(t, 4)

	actualTxsStatus := make([]*committerpb.TxStatus, 0, numTxs)
	for range 2 {
		batch := env.readOutputTxsStatus(t)
		for _, result := range batch.TxResult {
			actualTxsStatus = append(actualTxsStatus, result.Status)
		}
	}
	test.RequireProtoElementsMatch(t, expectedTxsStatus, actualTxsStatus)

	txProcessedTotalMetric := env.metrics.vcs.processedTotal
	txTotal := test.GetIntMetricValue(t, txProcessedTotalMetric)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	err := env.mockVcService.SubmitTransactions(ctx, &servicepb.VcBatch{
		Transactions: []*servicepb.VcTx{
			{Ref: committerpb.NewTxRef("untrackedTxID1", 1, 1)},
			{Ref: committerpb.NewTxRef("untrackedTxID2", 2, 2)},
		},
	})
	require.NoError(t, err)

	require.Never(t, func() bool {
		return test.GetIntMetricValue(t, txProcessedTotalMetric) > txTotal
	}, 2*time.Second, 1*time.Second)
}

// TestValidatorCommitterForwardsHeldCheckpoint checks that feedback reaches the sidecar
// and releases the checkpoint's node, even when the batch has no transaction statuses.
func TestValidatorCommitterForwardsHeldCheckpoint(t *testing.T) {
	t.Parallel()
	env := newVcMgrTestEnv(t, 1)

	const snapshotBlock = 42
	cpRef := committerpb.NewTxRef("cp-held-tx", 50, 0)
	env.mockVcService.HoldCheckpoint(cpRef, &servicepb.CheckpointFeedback{
		Signal:              servicepb.CheckpointFeedback_HOLD,
		Ref:                 cpRef,
		SnapshotBlockNumber: snapshotBlock,
	})

	cpNode := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: cpRef}}
	env.inputTxs <- dependencygraph.TxNodeBatch{cpNode}

	// The feedback reaches the sidecar even though the batch carries no status.
	held := env.readOutputTxsStatus(t)
	require.Empty(t, held.TxResult)
	require.NotNil(t, held.CheckpointFeedback)
	require.Equal(t, servicepb.CheckpointFeedback_HOLD, held.CheckpointFeedback.Signal)
	require.Equal(t, cpRef.TxId, held.CheckpointFeedback.Ref.GetTxId())
	require.EqualValues(t, snapshotBlock, held.CheckpointFeedback.SnapshotBlockNumber)

	// Release the node so later transactions do not wait on its writes.
	require.ElementsMatch(t, dependencygraph.TxNodeBatch{cpNode}, <-env.outputTxs)
	require.Zero(t, allPendingTxCount(env.validatorCommitterManager)[0],
		"the held checkpoint's node was never released, so its re-delivery would deadlock behind it")

	// Once the hash is ready, the same checkpoint can be submitted as a new node.
	env.mockVcService.ReleaseCheckpoint(cpRef)
	resubmitted := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: cpRef}}
	env.inputTxs <- dependencygraph.TxNodeBatch{resubmitted}

	committed := env.readOutputTxsStatus(t)
	require.Nil(t, committed.CheckpointFeedback)
	require.Len(t, committed.TxResult, 1)
	require.Equal(t, committerpb.Status_COMMITTED, committed.TxResult[0].Status.Status)
	require.Equal(t, cpRef.TxId, committed.TxResult[0].Status.Ref.TxId)
	require.ElementsMatch(t, dependencygraph.TxNodeBatch{resubmitted}, <-env.outputTxs)
	require.Zero(t, allPendingTxCount(env.validatorCommitterManager)[0])
}

// TestValidatorCommitterDropsEmptyStatusBatch checks that a batch with neither
// statuses nor feedback is dropped.
func TestValidatorCommitterDropsEmptyStatusBatch(t *testing.T) {
	t.Parallel()
	env := newVcMgrTestEnv(t, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	// These transactions are not tracked, so their statuses will be removed.
	require.NoError(t, env.mockVcService.SubmitTransactions(ctx, &servicepb.VcBatch{
		Transactions: []*servicepb.VcTx{
			{Ref: committerpb.NewTxRef("untracked-1", 1, 0)},
			{Ref: committerpb.NewTxRef("untracked-2", 1, 1)},
		},
	}))

	// The next batch must be received first, proving that the empty batch was dropped.
	txBatch, expectedStatus := createInputTxsNodeForTest(t, 2, 0, 2)
	env.inputTxs <- txBatch

	forwarded := env.readOutputTxsStatus(t)
	require.Nil(t, forwarded.CheckpointFeedback)
	test.RequireProtoElementsMatch(t, servicepb.NewTxResults(expectedStatus), forwarded.TxResult)
}

func (e *vcMgrTestEnv) readOutputTxsStatus(t *testing.T) *servicepb.TxStatusBatch {
	t.Helper()
	batch, ok := e.outputTxsStatus.read(t.Context())
	require.True(t, ok)
	return batch
}

func createInputTxsNodeForTest(t *testing.T, numTxs, valueSize int, blkNum uint64) (
	[]*dependencygraph.TransactionNode, []*committerpb.TxStatus,
) {
	t.Helper()

	txsNode := make([]*dependencygraph.TransactionNode, numTxs)
	expectedTxsStatus := make([]*committerpb.TxStatus, numTxs)

	for i := range numTxs {
		id := uuid.NewString()
		txsNode[i] = &dependencygraph.TransactionNode{
			VCTx: &servicepb.VcTx{
				Ref: committerpb.NewTxRef(id, blkNum, uint32(i)), //nolint:gosec
				Namespaces: []*applicationpb.TxNamespace{{
					BlindWrites: []*applicationpb.Write{{
						Value: utils.MustRead(rand.Reader, valueSize),
					}},
				}},
			},
		}
		//nolint:gosec // int -> uint32.
		expectedTxsStatus[i] = committerpb.NewTxStatus(committerpb.Status_COMMITTED, id, blkNum, uint32(i))
	}

	return txsNode, expectedTxsStatus
}
