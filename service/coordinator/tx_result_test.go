/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/test"
)

type vcResultStream struct {
	serviceStream
	batch *servicepb.TxStatusBatch
	done  bool
}

func (s *vcResultStream) Recv() (*servicepb.TxStatusBatch, error) {
	if s.done {
		return nil, io.EOF
	}
	s.done = true
	return s.batch, nil
}

func TestTxCountWithVersionsAndFeedback(t *testing.T) {
	t.Parallel()
	batch := txStatusBatch("a", "b")
	batch.TxResult[0].BlindWriteVersions = []*committerpb.NamespaceWriteVersions{{
		NsId:   "1",
		Writes: make([]*committerpb.CommittedWriteVersion, 30),
	}}
	batch.CheckpointFeedback = &servicepb.CheckpointFeedback{Signal: servicepb.CheckpointFeedback_HOLD}
	require.EqualValues(t, 3, txCount(batch))
	q := newTxStatusQueue(1)
	require.True(t, q.write(t.Context(), batch))
	require.EqualValues(t, 3, q.drain())
	require.Zero(t, q.len())
}

func TestValidatorCommitterFiltersWholeResults(t *testing.T) {
	t.Parallel()
	statuses := newTxStatusQueue(1)
	vc := newTestVCWorker(newTestPerfMetrics(), statuses)
	node := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: committerpb.NewTxRef("tracked", 10, 0)}}
	vc.addTxsBeingProcessed(dependencygraph.TxNodeBatch{node})
	good := &servicepb.TxResult{
		Status: committerpb.NewTxStatusFromRef(node.VCTx.Ref, committerpb.Status_COMMITTED),
		BlindWriteVersions: []*committerpb.NamespaceWriteVersions{{
			NsId:   "1",
			Writes: []*committerpb.CommittedWriteVersion{{Key: []byte("k"), Version: 0}},
		}},
	}
	untracked := &servicepb.TxResult{
		Status: committerpb.NewTxStatus(committerpb.Status_COMMITTED, "untracked", 10, 1),
		BlindWriteVersions: []*committerpb.NamespaceWriteVersions{{
			NsId:   "1",
			Writes: []*committerpb.CommittedWriteVersion{{Key: []byte("wrong"), Version: 9}},
		}},
	}
	stream := &vcResultStream{batch: &servicepb.TxStatusBatch{TxResult: []*servicepb.TxResult{untracked, good, good}}}
	nodes := make(chan dependencygraph.TxNodeBatch, 1)
	err := vc.receiveResultsAndForward(t.Context(), stream, channel.NewWriter(t.Context(), nodes))
	require.ErrorIs(t, err, io.EOF)
	batch, ok := statuses.read(t.Context())
	require.True(t, ok)
	require.Len(t, batch.TxResult, 1)
	require.Same(t, good, batch.TxResult[0])
	require.Equal(t, dependencygraph.TxNodeBatch{node}, <-nodes)
	require.Zero(t, vc.txBeingProcessed.Count())
}

func TestValidatorCommitterDropsCheckpointFeedbackAfterReassignment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	metrics := newTestPerfMetrics()
	statuses := newTxStatusQueue(4)
	oldVC := newTestVCWorker(metrics, statuses)
	currentVC := newTestVCWorker(metrics, statuses)
	cp := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: committerpb.NewTxRef("checkpoint", 10, 0)}}
	oldVC.addTxsBeingProcessed(dependencygraph.TxNodeBatch{cp})
	requeued := make(chan dependencygraph.TxNodeBatch, 1)
	oldVC.recoverPendingTransactions(channel.NewWriter(ctx, requeued))
	require.Len(t, requeued, 1)
	currentVC.addTxsBeingProcessed(<-requeued)

	nodes := make(chan dependencygraph.TxNodeBatch, 2)
	receive := func(vc *serviceWorker, batch *servicepb.TxStatusBatch) {
		stream := &vcResultStream{batch: batch}
		err := vc.receiveResultsAndForward(ctx, stream, channel.NewWriter(ctx, nodes))
		require.ErrorIs(t, err, io.EOF)
	}
	// Step 1: Drop stale feedback from the old VC after reassignment.
	t.Log("Step 1: Drop stale feedback from the old VC after reassignment")
	feedback := &servicepb.CheckpointFeedback{Signal: servicepb.CheckpointFeedback_HOLD, Ref: cp.VCTx.Ref}
	receive(oldVC, &servicepb.TxStatusBatch{CheckpointFeedback: feedback})
	require.Zero(t, statuses.len())
	require.Empty(t, nodes)

	// Step 2: Keep the old VC's ordinary result while dropping its stale feedback.
	t.Log("Step 2: Keep the old VC's ordinary result while dropping its stale feedback")
	ordinary := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: committerpb.NewTxRef("ordinary", 10, 1)}}
	oldVC.addTxsBeingProcessed(dependencygraph.TxNodeBatch{ordinary})
	result := &servicepb.TxResult{
		Status: committerpb.NewTxStatusFromRef(ordinary.VCTx.Ref, committerpb.Status_COMMITTED),
	}
	receive(oldVC, &servicepb.TxStatusBatch{TxResult: []*servicepb.TxResult{result}, CheckpointFeedback: feedback})
	require.Equal(t, 1, statuses.len())
	batch, ok := statuses.read(ctx)
	require.True(t, ok)
	require.Nil(t, batch.CheckpointFeedback)
	require.Len(t, batch.TxResult, 1)
	require.Same(t, result, batch.TxResult[0])
	require.Len(t, nodes, 1)
	require.Equal(t, dependencygraph.TxNodeBatch{ordinary}, <-nodes)

	// Step 3: Forward feedback from the current VC once and drop the duplicate.
	t.Log("Step 3: Forward feedback from the current VC once and drop the duplicate")
	receive(currentVC, &servicepb.TxStatusBatch{CheckpointFeedback: feedback})
	receive(currentVC, &servicepb.TxStatusBatch{CheckpointFeedback: feedback})
	require.Equal(t, 1, statuses.len())
	batch, ok = statuses.read(ctx)
	require.True(t, ok)
	test.RequireProtoEqual(t, feedback, batch.CheckpointFeedback)
	require.Empty(t, batch.TxResult)
	require.Len(t, nodes, 1)
	require.Equal(t, dependencygraph.TxNodeBatch{cp}, <-nodes)
	require.Zero(t, statuses.len())
}

func TestPendingResultForwardedBeforeDependencyRelease(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	statuses := newTxStatusQueue(0)
	vc := newTestVCWorker(newTestPerfMetrics(), statuses)
	node := &dependencygraph.TransactionNode{VCTx: &servicepb.VcTx{Ref: committerpb.NewTxRef("retry", 10, 0)}}
	vc.addTxsBeingProcessed(dependencygraph.TxNodeBatch{node})
	result := &servicepb.TxResult{
		Status: committerpb.NewTxStatusFromRef(node.VCTx.Ref, committerpb.Status_COMMITTED),
		BlindWriteVersions: []*committerpb.NamespaceWriteVersions{{
			NsId:   "1",
			Writes: []*committerpb.CommittedWriteVersion{{Key: []byte("k"), Version: 7}},
		}},
	}
	stream := &vcResultStream{batch: &servicepb.TxStatusBatch{TxResult: []*servicepb.TxResult{result}}}
	nodes := make(chan dependencygraph.TxNodeBatch)
	var receiveErr error
	done := test.RunServiceForTest(ctx, t, func(ctx context.Context) error {
		receiveErr = vc.receiveResultsAndForward(ctx, stream, channel.NewWriter(ctx, nodes))
		if errors.Is(receiveErr, io.EOF) {
			return nil
		}
		return receiveErr
	}, nil)
	// Both outputs are unbuffered. Releasing nodes first would deadlock before this read.
	batch, ok := statuses.read(ctx)
	require.True(t, ok)
	require.Same(t, result, batch.TxResult[0])
	released, ok := channel.NewReader(ctx, nodes).Read()
	require.True(t, ok)
	require.Equal(t, dependencygraph.TxNodeBatch{node}, released)
	require.True(t, done.WaitForReady(ctx))
	require.ErrorIs(t, receiveErr, io.EOF)
}

// newTestVCWorker returns a validator-committer worker without a connection, for driving
// receiveResultsAndForward with a fake stream.
func newTestVCWorker(metrics *perfMetrics, statuses *txStatusQueue) *serviceWorker {
	return &serviceWorker{params: &serviceManagerParams{
		adaptor:         &vcAdaptor{policyMgr: newPolicyManager()},
		outgoingResults: statuses,
		metrics:         metrics.vcs,
	}}
}
