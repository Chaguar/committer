/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/serve"
	"github.com/Chaguar/committer/utils/test"
)

const (
	recoveryVerifier = "verifier"
	recoveryVC       = "vc"
)

type recoveryTestServer struct {
	servicepb.UnimplementedVerifierServer
	servicepb.UnimplementedValidationAndCommitServiceServer
	disconnect *channel.Ready
	started    atomic.Bool
}

func TestManagersReconnectWithFullInput(t *testing.T) {
	t.Parallel()
	for _, name := range []string{recoveryVerifier, recoveryVC} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testManagerReconnectWithFullInput(t, name)
		})
	}
}

func testManagerReconnectWithFullInput(t *testing.T, serviceKind string) {
	t.Helper()
	verifier := serviceKind == recoveryVerifier
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	server := &recoveryTestServer{disconnect: channel.NewReady()}
	config := test.NewLocalHostServiceConfig(test.InsecureTLSConfig)
	config.GRPC.FlowControl.InitialWindowSize = 64 * 1024
	test.ServeForTest(t.Context(), t, config, server)

	clientConfig := test.ServerToMultiClientConfig(test.InsecureTLSConfig, config)
	input := make(chan dependencygraph.TxNodeBatch, 1)
	output := make(chan dependencygraph.TxNodeBatch, 1)
	statuses := newTxStatusQueue(1)
	metrics := newTestPerfMetrics()
	policy := newPolicyManager()

	test.RunServiceForTest(t.Context(), t, func(ctx context.Context) error {
		if verifier {
			manager := newSignatureVerifierManager(&signVerifierManagerConfig{
				clientConfig: clientConfig, incomingTxsForValidation: input, outgoingValidatedTxs: output,
				metrics: metrics, policyManager: policy,
			})
			return connection.FilterStreamRPCError(manager.run(ctx))
		}
		manager := newValidatorCommitterManager(&validatorCommitterManagerConfig{
			clientConfig: clientConfig, incomingTxsForValidationCommit: input, outgoingValidatedTxsNode: output,
			outgoingTxsStatus: statuses, metrics: metrics, policyMgr: policy,
		})
		return connection.FilterStreamRPCError(manager.run(ctx))
	}, nil)

	readOutput := func() dependencygraph.TxNodeBatch {
		t.Helper()
		if verifier {
			return requireRecoveryOutput(ctx, t, output, nil)
		}
		return requireRecoveryOutput(ctx, t, output, statuses)
	}
	writer := channel.NewWriter(ctx, input)
	completed := recoveryTestNode("completed", 0, nil)
	pending := recoveryTestNode("pending", 1, nil)

	// Step 1: Leave one initial transaction unresolved.
	t.Log("Step 1: Leave one initial transaction unresolved")
	require.True(t, writer.Write(dependencygraph.TxNodeBatch{completed, pending}))
	require.Equal(t, dependencygraph.TxNodeBatch{completed}, readOutput())

	// Step 2: Fill the internal new-work queue while the server is not reading.
	t.Log("Step 2: Fill the internal new-work queue while the server is not reading")
	// gRPC can accept one large send before exhausting its write quota. The next send
	// stalls at the stream window. The remaining three batches occupy the manager queue,
	// the dispatcher's waiting list, and the upstream input, respectively.
	const freshBatches = 5
	want := make(dependencygraph.TxNodeBatch, 1, 1+freshBatches)
	want[0] = pending
	payload := make([]byte, 256*1024)
	for i := range freshBatches {
		node := recoveryTestNode(fmt.Sprintf("fresh-%d", i), uint32(i+2), payload)
		want = append(want, node)
		require.True(t, writer.Write(dependencygraph.TxNodeBatch{node}), "could not fill new-work queue")
	}

	// Verify the input is blocked in case a gRPC change lets the stream buffer more.
	overflow := recoveryTestNode("overflow", freshBatches+2, payload)
	require.False(t, writer.WriteWithTimeout(dependencygraph.TxNodeBatch{overflow}, 100*time.Millisecond),
		"new-work queue is not full")
	require.NoError(t, ctx.Err(), "test context ended before backpressure was verified")

	// Step 3: End the stalled stream, then collect exactly one result per remaining transaction.
	t.Log("Step 3: End the stalled stream and check recovery")
	server.disconnect.SignalReady()
	var got dependencygraph.TxNodeBatch
	for len(got) < len(want) {
		got = append(got, readOutput()...)
	}
	require.ElementsMatch(t, want, got)

	// A later result on the same stream also rules out an extra completion left in the queue.
	last := dependencygraph.TxNodeBatch{recoveryTestNode("last", freshBatches+2, nil)}
	require.True(t, writer.Write(last))
	require.Equal(t, last, readOutput())

	processed := metrics.vcs.processedTotal
	if verifier {
		processed = metrics.verifiers.processedTotal
	}
	test.EventuallyIntMetric(t, len(want)+2, processed, time.Second, 10*time.Millisecond)
}

func TestActiveWorkerSplitsMultiblockRetries(t *testing.T) {
	t.Parallel()
	for _, name := range []string{recoveryVerifier, recoveryVC} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testActiveWorkerSplitsMultiblockRetries(t, name)
		})
	}
}

func testActiveWorkerSplitsMultiblockRetries(t *testing.T, serviceKind string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	config := test.NewLocalHostServiceConfig(test.InsecureTLSConfig)
	test.ServeForTest(t.Context(), t, config, &recoveryTestServer{})
	conns, err := connection.NewConnectionPerEndpoint(test.ServerToMultiClientConfig(test.InsecureTLSConfig, config))
	require.NoError(t, err)
	t.Cleanup(func() { connection.CloseConnectionsLog(conns...) })

	fresh := make(chan dependencygraph.TxNodeBatch)
	retries := make(chan dependencygraph.TxNodeBatch)
	work := make(chan dispatchedTxBatch, 1)
	test.RunServiceForTest(ctx, t, func(ctx context.Context) error {
		dispatchTxBatches(ctx, fresh, retries, work)
		return nil
	}, nil)

	output := make(chan dependencygraph.TxNodeBatch, 1)
	metrics, policy := newTestPerfMetrics(), newPolicyManager()
	var statuses *txStatusQueue
	if serviceKind == recoveryVC {
		statuses = newTxStatusQueue(1)
	}
	test.RunServiceForTest(ctx, t, func(ctx context.Context) error {
		reader := channel.NewReader(ctx, work)
		writer := channel.NewWriter(ctx, output)
		if serviceKind == recoveryVerifier {
			worker := newSignatureVerifier(&signVerifierManagerConfig{
				metrics: metrics, policyManager: policy,
			}, conns[0])
			return connection.FilterStreamRPCError(worker.sendTransactionsAndForwardStatus(ctx, reader, writer))
		}
		worker := newValidatorCommitter(conns[0], metrics, policy)
		return connection.FilterStreamRPCError(worker.sendTransactionsAndForwardStatus(ctx, reader, writer, statuses))
	}, nil)

	// Step 1: Complete a fresh transaction to get past first-batch splitting.
	t.Log("Step 1: Complete a fresh transaction to get past first-batch splitting")
	writer := channel.NewWriter(ctx, fresh)
	warmup := dependencygraph.TxNodeBatch{recoveryTestNode("warmup", 0, nil)}
	require.True(t, writer.Write(warmup))
	require.Equal(t, warmup, requireRecoveryOutput(ctx, t, output, statuses))

	// Step 2: Hand the active worker unresolved transactions from two blocks.
	t.Log("Step 2: Replay a multi-block batch on the active stream")
	first := recoveryTestNode("retry-first", 1, nil)
	second := recoveryTestNode("retry-second", 0, nil)
	second.VCTx.Ref.BlockNum++ // Both request types share the same reference.
	require.True(t, channel.NewWriter(ctx, retries).Write(dependencygraph.TxNodeBatch{first, second}))

	// The test server replies once per wire request. A combined replay would return two nodes at once.
	got := requireRecoveryOutput(ctx, t, output, statuses)
	require.Len(t, got, 1)
	next := requireRecoveryOutput(ctx, t, output, statuses)
	require.Len(t, next, 1)
	require.ElementsMatch(t, dependencygraph.TxNodeBatch{first, second}, append(got, next...))

	last := dependencygraph.TxNodeBatch{recoveryTestNode("last", 2, nil)}
	require.True(t, writer.Write(last))
	require.Equal(t, last, requireRecoveryOutput(ctx, t, output, statuses))
}

func TestReplayBatchCapacityScalesWithBlockSize(t *testing.T) {
	t.Parallel()

	const blockCount = 16
	verifierBatch := &servicepb.VerifierBatch{Requests: make([]*servicepb.TxWithRef, 0, blockCount)}
	vcBatch := make([]*servicepb.VcTx, 0, blockCount)
	for block := range blockCount {
		node := recoveryTestNode("replay", 0, nil)
		node.VCTx.Ref.BlockNum = uint64(block)
		verifierBatch.Requests = append(verifierBatch.Requests, node.VerifierTx)
		vcBatch = append(vcBatch, node.VCTx)
	}

	verifier := &replayVerifierStream{}
	require.NoError(t, splitAndSendToVerifier(verifier, verifierBatch))
	require.Equal(t, blockCount, verifier.batches)
	require.LessOrEqual(t, verifier.capacity, 2*blockCount)

	vc := &replayVCStream{}
	require.NoError(t, splitAndSendToVC(vc, vcBatch))
	require.Equal(t, blockCount, vc.batches)
	require.LessOrEqual(t, vc.capacity, 2*blockCount)
}

// Capture capacity before gRPC serialization, which only preserves slice length.
type replayVerifierStream struct {
	servicepb.Verifier_StartStreamClient
	batches, capacity int
}

func (s *replayVerifierStream) Send(batch *servicepb.VerifierBatch) error {
	s.batches++
	s.capacity += cap(batch.Requests)
	return nil
}

type replayVCStream struct {
	servicepb.ValidationAndCommitService_StartValidateAndCommitStreamClient
	batches, capacity int
}

func (s *replayVCStream) Send(batch *servicepb.VcBatch) error {
	s.batches++
	s.capacity += cap(batch.Transactions)
	return nil
}

func requireRecoveryOutput(
	ctx context.Context, t *testing.T, output <-chan dependencygraph.TxNodeBatch, statuses *txStatusQueue,
) dependencygraph.TxNodeBatch {
	t.Helper()
	batch, ok := channel.NewReader(ctx, output).Read()
	require.True(t, ok, "manager did not deliver transaction results")
	if statuses != nil {
		statusBatch, ok := statuses.read(ctx)
		require.True(t, ok)
		require.Len(t, statusBatch.TxResult, len(batch))
		for i, node := range batch {
			test.RequireProtoEqual(t, node.VCTx.Ref, statusBatch.TxResult[i].Status.Ref)
		}
	}
	return batch
}

func recoveryTestNode(id string, index uint32, payload []byte) *dependencygraph.TransactionNode {
	ref := committerpb.NewTxRef(id, 1, index)
	namespaces := []*applicationpb.TxNamespace{{
		NsId:        "test",
		BlindWrites: []*applicationpb.Write{{Key: []byte(id), Value: payload}},
	}}
	return &dependencygraph.TransactionNode{
		VCTx:       &servicepb.VcTx{Ref: ref, Namespaces: namespaces},
		VerifierTx: &servicepb.TxWithRef{Ref: ref, Content: &applicationpb.Tx{Namespaces: namespaces}},
	}
}

func (s *recoveryTestServer) RegisterService(servers serve.Servers) {
	servicepb.RegisterVerifierServer(servers.GRPC, s)
	servicepb.RegisterValidationAndCommitServiceServer(servers.GRPC, s)
}

func (s *recoveryTestServer) StartStream(stream servicepb.Verifier_StartStreamServer) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			return err
		}
		refs := make([]*committerpb.TxRef, 0, len(batch.Requests))
		for _, tx := range batch.Requests {
			refs = append(refs, tx.Ref)
		}
		if err := s.reply(stream, refs); err != nil {
			return err
		}
	}
}

func (s *recoveryTestServer) StartValidateAndCommitStream(
	stream servicepb.ValidationAndCommitService_StartValidateAndCommitStreamServer,
) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			return err
		}
		refs := make([]*committerpb.TxRef, 0, len(batch.Transactions))
		for _, tx := range batch.Transactions {
			refs = append(refs, tx.Ref)
		}
		if err := s.reply(stream, refs); err != nil {
			return err
		}
	}
}

func (s *recoveryTestServer) reply(stream grpc.ServerStream, refs []*committerpb.TxRef) error {
	first := s.disconnect != nil && s.started.CompareAndSwap(false, true)
	if first {
		refs = refs[:1]
	}
	results := make([]*servicepb.TxResult, 0, len(refs))
	for _, ref := range refs {
		results = append(results, &servicepb.TxResult{
			Status: committerpb.NewTxStatusFromRef(ref, committerpb.Status_COMMITTED),
		})
	}
	if err := stream.SendMsg(&servicepb.TxStatusBatch{TxResult: results}); err != nil || !first {
		return err
	}
	if !s.disconnect.WaitForReady(stream.Context()) {
		return stream.Context().Err()
	}
	return status.Error(codes.Unavailable, "test disconnected stream")
}
