/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package mock

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/test"
)

func TestCoordinatorBlockProcessing(t *testing.T) {
	t.Parallel()
	_, servers := StartMockCoordinatorService(t, test.StartServerParameters{})
	client := servicepb.NewCoordinatorClient(test.NewInsecureConnection(t, &servers.Configs[0].GRPC.Endpoint))
	stream, err := client.BlockProcessing(t.Context())
	require.NoError(t, err)

	// Step 1: rejected TXs get a status too, so they must count as in progress until then.
	t.Log("Step 1: a batch of only rejected TXs")
	require.NoError(t, stream.Send(&servicepb.CoordinatorBatch{Rejected: []*committerpb.TxStatus{
		committerpb.NewTxStatus(committerpb.Status_MALFORMED_BAD_ENVELOPE, "rejected-tx", 5, 0),
	}}))
	requireStatusCount(t, stream, 1)
	requireNextBlock(t, client, 0)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		idle, idleErr := client.NoPendingTransactionProcessing(t.Context(), nil)
		require.NoError(ct, idleErr)
		require.True(ct, idle.GetValue())
	}, 5*time.Second, 10*time.Millisecond)

	// Step 2: processing empty and nonempty batches does not advance the reported height.
	t.Log("Step 2: an empty batch, then an older block")
	require.NoError(t, stream.Send(&servicepb.CoordinatorBatch{}))
	require.NoError(t, stream.Send(&servicepb.CoordinatorBatch{Txs: []*servicepb.TxWithRef{
		{Ref: committerpb.NewTxRef("old-tx", 3, 0)},
	}}))
	requireStatusCount(t, stream, 1)
	requireNextBlock(t, client, 0)

	t.Log("Step 3: SetLastCommittedBlockNumber sets the next block")
	_, err = client.SetLastCommittedBlockNumber(t.Context(), &servicepb.BlockRef{Number: 9})
	require.NoError(t, err)
	requireNextBlock(t, client, 10)

	t.Log("Step 4: GetTransactionsStatus omits unknown TXs")
	res, err := client.GetTransactionsStatus(t.Context(), &committerpb.TxIDsBatch{
		TxIds: []string{"rejected-tx", "unknown-tx"},
	})
	require.NoError(t, err)
	require.Len(t, res.TxResult, 1)
	require.Equal(t, "rejected-tx", res.TxResult[0].Status.Ref.TxId)
}

func TestCoordinatorDisconnectRetiresUnfinishedWork(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		c := NewMockCoordinator()
		_, err := c.SetLastCommittedBlockNumber(t.Context(), &servicepb.BlockRef{Number: 1})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := newCoordinatorTestStream(ctx, 1, "sent", "blocked", "queued")
		done := make(chan error, 1)
		go func() { done <- c.BlockProcessing(first) }()

		result, ok := first.results.Read()
		require.True(t, ok)
		require.Equal(t, "sent", result.TxResult[0].Status.Ref.TxId)
		synctest.Wait()
		// The second send is blocked and the third batch is still queued.
		require.EqualValues(t, 2, c.numTxsInProgress.Load())
		cancel()
		require.Equal(t, codes.Canceled, status.Code(<-done))

		idle, err := c.NoPendingTransactionProcessing(t.Context(), nil)
		require.NoError(t, err)
		require.True(t, idle.GetValue(), "abandoned work must not hold recovery open")

		cached, err := c.GetTransactionsStatus(t.Context(), &committerpb.TxIDsBatch{
			TxIds: []string{"sent", "blocked", "queued"},
		})
		require.NoError(t, err)
		require.Len(t, cached.TxResult, 2)
		require.Equal(t, "sent", cached.TxResult[0].Status.Ref.TxId)
		require.Equal(t, "blocked", cached.TxResult[1].Status.Ref.TxId)
		next, err := c.GetNextBlockNumberToCommit(t.Context(), nil)
		require.NoError(t, err)
		require.EqualValues(t, 2, next.Number, "cached results must not advance the reported height")

		reconnectCtx, disconnect := context.WithCancel(t.Context())
		defer disconnect()
		second := newCoordinatorTestStream(reconnectCtx, next.Number, "blocked", "queued")
		go func() { done <- c.BlockProcessing(second) }()
		result, ok = second.results.Read()
		require.True(t, ok)
		require.Equal(t, "blocked", result.TxResult[0].Status.Ref.TxId)
		require.EqualValues(t, 2, result.TxResult[0].Status.Ref.BlockNum)
		result, ok = second.results.Read()
		require.True(t, ok)
		require.Equal(t, "queued", result.TxResult[0].Status.Ref.TxId)
		require.EqualValues(t, 3, result.TxResult[0].Status.Ref.BlockNum)
		disconnect()
		require.Equal(t, codes.Canceled, status.Code(<-done))
		require.Zero(t, c.numTxsInProgress.Load())
	})
}

func requireStatusCount(
	t *testing.T,
	stream grpc.BidiStreamingClient[servicepb.CoordinatorBatch, servicepb.TxStatusBatch],
	expected int,
) {
	t.Helper()
	// The mock splits the statuses into random chunks.
	for received := 0; received < expected; {
		res, err := stream.Recv()
		require.NoError(t, err)
		received += len(res.TxResult)
	}
}

func requireNextBlock(t *testing.T, client servicepb.CoordinatorClient, expected uint64) {
	t.Helper()
	next, err := client.GetNextBlockNumberToCommit(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, expected, next.Number)
}

// coordinatorTestStream allows the test to stall status delivery without network I/O.
type coordinatorTestStream struct {
	servicepb.Coordinator_BlockProcessingServer
	ctx     context.Context //nolint:containedctx // Mirrors the context held by a gRPC stream.
	txIDs   []string
	next    uint64
	results channel.ReaderWriter[*servicepb.TxStatusBatch]
}

func newCoordinatorTestStream(ctx context.Context, firstBlock uint64, txIDs ...string) *coordinatorTestStream {
	return &coordinatorTestStream{
		ctx:     ctx,
		txIDs:   txIDs,
		next:    firstBlock,
		results: channel.Make[*servicepb.TxStatusBatch](ctx, 0),
	}
}

func (s *coordinatorTestStream) Context() context.Context {
	return s.ctx
}

func (s *coordinatorTestStream) Recv() (*servicepb.CoordinatorBatch, error) {
	if len(s.txIDs) == 0 {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	txID := s.txIDs[0]
	s.txIDs = s.txIDs[1:]
	ref := committerpb.NewTxRef(txID, s.next, 0)
	s.next++
	return &servicepb.CoordinatorBatch{Txs: []*servicepb.TxWithRef{{Ref: ref}}}, nil
}

func (s *coordinatorTestStream) Send(batch *servicepb.TxStatusBatch) error {
	if !s.results.Write(batch) {
		return s.ctx.Err()
	}
	return nil
}
