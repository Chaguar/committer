/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/utils/test"
)

func TestVCStreamReconnectUnderBackpressure(t *testing.T) {
	t.Parallel()

	limits := defaultTestResourceLimits()
	limits.MaxWorkersForPreparer = 1
	limits.MaxWorkersForValidator = 1
	limits.MaxWorkersForCommitter = 1
	limits.MinTransactionBatchSize = 1
	env := NewValidatorAndCommitServiceTestEnv(t, &TestEnvOpts{ResourceLimits: limits})
	const nsID = "3"
	env.DBEnv.populateData(t, []string{nsID}, nil, nil, nil)

	vc := env.VCServices[0]
	q := vc.queues
	// Besides queued batches, the sender, committer, validator, preparer and batcher can each hold one.
	// Send one more so the receiver must wait to enqueue it.
	batchCount := 6 + cap(q.txsStatus) + cap(q.validatedTxs) + cap(q.preparedTxs) +
		cap(q.toPrepareTxs) + cap(q.receivedTxBatch)

	batches := make([]*servicepb.VcBatch, batchCount)
	expected := make(map[string]*committerpb.TxStatus, batchCount)
	for i := range batches {
		id := fmt.Sprintf("backpressure-%d", i)
		ref := committerpb.NewTxRef(id, 1, uint32(i))
		tx := &servicepb.VcTx{Ref: ref}
		status := committerpb.Status_COMMITTED
		if i == len(batches)-1 {
			// The last batch never enters the old queue; replay must return its supplied invalid status.
			status = committerpb.Status_ABORTED_SIGNATURE_INVALID
			tx.PrelimInvalidTxStatus = new(status)
		} else {
			tx.Namespaces = []*applicationpb.TxNamespace{{
				NsId:        nsID,
				BlindWrites: []*applicationpb.Write{{Key: []byte(id), Value: []byte("value")}},
			}}
		}
		batches[i] = &servicepb.VcBatch{Transactions: []*servicepb.VcTx{tx}}
		expected[id] = &committerpb.TxStatus{Ref: tx.Ref, Status: status}
	}

	// Step 1: Hold the old stream's first result and fill the pipeline.
	t.Log("Step 1: Saturate the VC pipeline")
	cancelOld, oldDone := startBackpressuredStream(t, vc, batches)
	test.EventuallyIntMetric(t, batchCount, vc.metrics.transactionReceivedTotal, 10*time.Second, 10*time.Millisecond,
		"the old receiver must read the batch that cannot fit")
	require.Len(t, q.receivedTxBatch, cap(q.receivedTxBatch))

	// Step 2: Check that cancellation releases the slot without making space in the input queue.
	t.Log("Step 2: Cancel the old stream without draining the queue")
	cancelOld()
	select {
	case <-oldDone:
	case <-time.After(3 * time.Second):
		t.Fatal("old VC handler did not exit while the input queue was full")
	}
	require.Len(t, q.receivedTxBatch, cap(q.receivedTxBatch))

	// Step 3: Check all queued results before replay can hide any loss.
	t.Log("Step 3: Reconnect and drain queued statuses")
	ctx, _ := createContext(t)
	client := createValidatorAndCommitClientWithTLS(t, env.Endpoints[0], test.InsecureTLSConfig)
	replacement, err := client.StartValidateAndCommitStream(ctx)
	require.NoError(t, err)

	// The old sender took the first result, and cancellation kept the last batch out of the queue.
	for _, original := range batches[1 : len(batches)-1] {
		queued, err := replacement.Recv()
		require.NoError(t, err)
		require.Len(t, queued.TxResult, 1)
		id := original.Transactions[0].Ref.TxId
		test.RequireProtoEqual(t, expected[id], queued.TxResult[0].Status)
	}

	// Step 4: Replay every batch and check its status independently of the original results.
	t.Log("Step 4: Replay and verify final statuses")
	for _, batch := range batches {
		require.NoError(t, replacement.Send(batch))
	}

	seen := make(map[string]struct{}, len(expected))
	for len(seen) < len(expected) {
		batch, err := replacement.Recv()
		require.NoError(t, err)
		for _, result := range batch.TxResult {
			id := result.Status.Ref.TxId
			require.Contains(t, expected, id)
			test.RequireProtoEqual(t, expected[id], result.Status)
			seen[id] = struct{}{}
		}
	}
}

func startBackpressuredStream(t *testing.T, vc *ValidatorCommitterService, batches []*servicepb.VcBatch) (
	context.CancelFunc, <-chan struct{},
) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	stream := &backpressuredStream{ctx: ctx, incoming: make(chan *servicepb.VcBatch, len(batches))}
	for _, batch := range batches {
		stream.incoming <- batch
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = vc.StartValidateAndCommitStream(stream)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
			return
		default:
		}
		// Ensure the old implementation can unwind after the regression assertion fails.
		select {
		case <-vc.queues.receivedTxBatch:
		default:
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("old VC handler did not exit during cleanup")
		}
	})

	return cancel, done
}

// backpressuredStream blocks status sends until cancellation, then returns the context error.
type backpressuredStream struct {
	servicepb.ValidationAndCommitService_StartValidateAndCommitStreamServer
	ctx      context.Context //nolint:containedctx // Models the context owned by the gRPC stream.
	incoming chan *servicepb.VcBatch
}

func (s *backpressuredStream) Context() context.Context { return s.ctx }

func (s *backpressuredStream) Recv() (*servicepb.VcBatch, error) {
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case batch := <-s.incoming:
		return batch, nil
	}
}

func (s *backpressuredStream) Send(*servicepb.TxStatusBatch) error {
	<-s.ctx.Done()
	return s.ctx.Err()
}
