/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/utils/retry"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/utils"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/grpcerror"
	"github.com/Chaguar/committer/utils/monitoring/promutil"
)

type (
	// serviceManager manages the communication with a pool of service instances that
	// process transaction batches: it sends batches to them, applies the returned
	// statuses to the transaction nodes, and forwards the results onward.
	//
	// Both the signature verifier manager and the validator-committer manager are
	// instances of it; the per-service behavior lives in their serviceAdaptor.
	serviceManager struct {
		params serviceManagerParams
		// workers holds all the active workers. It is not read by the manager itself,
		// only by tests.
		workers atomic.Pointer[[]*serviceWorker]
	}

	// serviceManagerParams collects the wiring of a single service manager.
	serviceManagerParams struct {
		clientConfig *connection.MultiClientConfig
		adaptor      serviceAdaptor
		incomingTxs  <-chan dependencygraph.TxNodeBatch
		outgoingTxs  chan<- dependencygraph.TxNodeBatch
		// outgoingResults receives the status batches produced by the workers. It is nil for
		// managers that do not forward statuses, such as the verifier manager.
		outgoingResults *txStatusQueue
		metrics         *managerMetrics
	}

	// serviceAdaptor adapts the shared manager to a specific service.
	serviceAdaptor interface {
		// NewStream creates a new independent stream for a worker.
		NewStream(ctx context.Context, conn *grpc.ClientConn) (serviceStream, error)
		// ApplyResult applies a returned status to its transaction node.
		ApplyResult(txNode *dependencygraph.TransactionNode, status *committerpb.TxStatus)
	}

	// serviceStream adapts a specific service's bidirectional stream to the shared manager.
	serviceStream interface {
		// Send submits a transaction batch on the stream.
		Send(txsNode dependencygraph.TxNodeBatch) error
		// Recv receives a result batch from the stream.
		Recv() (*servicepb.TxStatusBatch, error)
	}

	// serviceWorker handles the communication with a single service instance.
	serviceWorker struct {
		conn   *grpc.ClientConn
		params *serviceManagerParams

		// txBeingProcessed stores the transactions currently being processed by this service
		// instance, so a returned status can be matched back to its transaction node.
		txBeingProcessed utils.SyncMap[servicepb.Height, *dependencygraph.TransactionNode]
	}
)

// run starts the service manager and all its workers.
func (m *serviceManager) run(ctx context.Context) error {
	p := m.params

	// Create connections to all service endpoints before starting any goroutine, so a failure
	// here has nothing to stop.
	// Let the manager observe stream failures and requeue pending transactions rather than
	// letting gRPC retry an unacknowledged stream behind the manager's back.
	connections, connErr := connection.NewConnectionPerEndpoint(p.clientConfig, grpc.WithDisableRetry())
	if connErr != nil {
		return fmt.Errorf("failed to create connections: %w", connErr)
	}
	defer connection.CloseConnectionsLog(connections...)
	logger.Infof("Connections to %d services will be opened", len(connections))

	g, eCtx := errgroup.WithContext(ctx)

	// Create internal transaction queue.
	txQueue := channel.NewReaderWriter(eCtx, make(chan dependencygraph.TxNodeBatch, cap(p.outgoingTxs)))
	g.Go(func() error {
		ingestIncomingTxsToInternalQueue(channel.NewReader(eCtx, p.incomingTxs), txQueue)
		return nil
	})

	// Create a worker for each connection.
	workers := make([]*serviceWorker, len(connections))
	for i, conn := range connections {
		p.metrics.connection.Disconnected(conn.CanonicalTarget())
		workers[i] = &serviceWorker{
			conn:   conn,
			params: &m.params,
		}
	}

	// Store the workers before starting them, so a test that sees a stream also sees its worker.
	m.workers.Store(&workers)

	for _, w := range workers {
		g.Go(func() error {
			return retry.Sustain(eCtx, p.clientConfig.Retry, func() error {
				defer w.recoverPendingTransactions(txQueue)
				return w.processTxsAndForwardResults(eCtx, txQueue)
			})
		})
	}

	return utils.ProcessErr(g.Wait(), "service manager failed")
}

func ingestIncomingTxsToInternalQueue(
	incomingTxs channel.Reader[dependencygraph.TxNodeBatch],
	txQueue channel.Writer[dependencygraph.TxNodeBatch],
) {
	for {
		txsNode, ctxAlive := incomingTxs.Read()
		if !ctxAlive {
			return
		}
		txQueue.Write(txsNode)
	}
}

// processTxsAndForwardResults manages a single bidirectional stream with the service.
func (w *serviceWorker) processTxsAndForwardResults(
	ctx context.Context,
	inputTxs channel.ReaderWriter[dependencygraph.TxNodeBatch],
) error {
	label := w.conn.CanonicalTarget()
	defer w.params.metrics.connection.Disconnected(label)

	g, gCtx := errgroup.WithContext(ctx)

	// We create a new stream for each attempt to reset the adaptor's stream state (if any).
	stream, err := w.params.adaptor.NewStream(gCtx, w.conn)
	if err != nil {
		return errors.Join(retry.ErrBackOff, err)
	}

	// If the stream is started, the connection has been established.
	w.params.metrics.connection.Connected(label)

	// NOTE: sendTxsToService and receiveResultsAndForward must always return an error on exit.
	g.Go(func() error {
		return w.sendTxsToService(stream, inputTxs.WithContext(gCtx))
	})

	g.Go(func() error {
		// NOTE: The output writes must not depend on the stream context, so `ctx` is the
		//       manager's context rather than gCtx. receiveResultsAndForward removes a
		//       transaction from txBeingProcessed before its results are queued. Were the
		//       writes bound to the stream, every stream failure would abort them mid-batch,
		//       and a batch whose statuses were already queued would be re-queued and
		//       processed again. The service is idempotent, so it would re-emit those
		//       statuses, and Service.numTxsInProgress would be decremented twice for one
		//       transaction. The idle handshake relies on retiring each admitted transaction
		//       exactly once; a duplicate decrement could report idle early or prevent reconnect.
		return w.receiveResultsAndForward(ctx, stream, channel.NewWriter(ctx, w.params.outgoingTxs))
	})

	return utils.ProcessErr(g.Wait(), "worker stream processing failed")
}

func (w *serviceWorker) sendTxsToService(
	stream serviceStream,
	inputTxs channel.Reader[dependencygraph.TxNodeBatch],
) error {
	firstBatch := true
	for {
		txsNode, ctxAlive := inputTxs.Read()
		if !ctxAlive {
			return errors.Wrap(inputTxs.Context().Err(), "context ended")
		}
		if len(txsNode) == 0 {
			continue
		}

		w.addTxsBeingProcessed(txsNode)

		txBatches := []dependencygraph.TxNodeBatch{txsNode}
		if firstBatch {
			txBatches = splitBatchByBlock(txsNode)
			firstBatch = false
		}

		for _, tb := range txBatches {
			if err := stream.Send(tb); err != nil {
				return errors.Wrap(err, "sending to stream failed")
			}
		}
	}
}

// splitBatchByBlock splits a batch by block number to avoid gRPC message size limits.
// We group transactions by block to ensure our batch sizes do not exceed the gRPC message limit.
// This strategy prevents RESOURCE_EXHAUSTED errors because the orderer's maximum block size
// will be configured to be safely smaller than the gRPC send/receive limit.
// Splitting a block's transactions further is deferred until the orderer enforces that limit
// on the configuration in the config block.
func splitBatchByBlock(txsNode dependencygraph.TxNodeBatch) []dependencygraph.TxNodeBatch {
	blkToBatch := make(map[uint64]dependencygraph.TxNodeBatch)
	for _, txNode := range txsNode {
		blkNum := txNode.VCTx.Ref.BlockNum
		txBatch, ok := blkToBatch[blkNum]
		if !ok {
			txBatch = make(dependencygraph.TxNodeBatch, 0, len(txsNode))
		}
		blkToBatch[blkNum] = append(txBatch, txNode)
	}

	if len(blkToBatch) < 2 {
		return []dependencygraph.TxNodeBatch{txsNode}
	}

	return slices.Collect(maps.Values(blkToBatch))
}

func (w *serviceWorker) receiveResultsAndForward(
	ctx context.Context,
	stream serviceStream,
	outputTxsNode channel.Writer[dependencygraph.TxNodeBatch],
) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			return classifyStreamRecvError(err)
		}
		logger.Debugf("Received batch with %d TX results", len(batch.TxResult))

		txsNode, untrackedIdx := w.getTxsAndApplyResults(batch.TxResult)
		batch.TxResult = dropUntrackedResults(batch.TxResult, untrackedIdx)

		// A held or halted checkpoint has no status, so getTxsAndApplyResults cannot release it.
		// Release its node here so a retry does not wait on the old node forever.
		if node := w.checkpointNodeToRelease(batch.CheckpointFeedback); node != nil {
			txsNode = append(txsNode, node)
		} else {
			// Untracked feedback must not count as another completion or reach the sidecar.
			batch.CheckpointFeedback = nil
		}

		// Forward feedback even without statuses so the sidecar can retry or stop.
		if len(batch.TxResult) == 0 && batch.CheckpointFeedback == nil {
			continue
		}

		// NOTE: getTxsAndApplyResults removes the transactions from txBeingProcessed before their
		//       results are queued, so a failed write must return them to the map. Otherwise
		//       recoverPendingTransactions has nothing to re-queue and the transactions are lost:
		//       their status never reaches the sidecar, and their nodes never free their dependents
		//       in the dependency graph.
		// NOTE: The statuses are written first, and the nodes are forwarded only if that
		//       succeeded (`||` short-circuits), so the dependency graph never frees the
		//       dependents of a batch whose statuses were dropped. The reverse order of failure —
		//       statuses delivered, nodes dropped, batch re-queued — would deliver those statuses
		//       twice; what rules it out is that both writes are bound to the manager's context,
		//       see processTxsAndForwardResults.
		if !w.writeResults(ctx, batch) || !outputTxsNode.Write(txsNode) {
			w.addTxsBeingProcessed(txsNode)
			return errors.Wrap(ctx.Err(), "context ended")
		}

		promutil.AddToCounter(w.params.metrics.processedTotal, len(batch.TxResult))
	}
}

// classifyStreamRecvError maps a receive error from a service stream to a retry decision. An
// InvalidArgument is not retryable: it means the request we sent can never be accepted, which
// points at corrupted or altered state, or at a bug in the committer. Every other error ends
// the stream and is retried under the sustain policy.
func classifyStreamRecvError(err error) error {
	if grpcerror.HasCode(err, codes.InvalidArgument) {
		return errors.Join(retry.ErrNonRetryable, err)
	}
	// The stream ended or the manager was closed.
	return errors.Wrap(err, "receive from stream ended with error")
}

// dropUntrackedResults removes the results at the given indices, which have no transaction node
// to be matched with. They can occur only when the service restarts, as it might receive the same
// transaction twice and report its status twice, while the txBeingProcessed lookup succeeds only
// once. Negligible performance impact is fine as this is a rare case.
func dropUntrackedResults(results []*servicepb.TxResult, untrackedIdx []int) []*servicepb.TxResult {
	for _, i := range slices.Backward(untrackedIdx) {
		results = append(results[:i], results[i+1:]...)
	}
	return results
}

// writeResults forwards the result batch to the manager's result queue.
// It is a no-op for managers that do not forward statuses, such as the verifier manager.
//
// NOTE: The statuses the validator-committer manager queues here are read by the coordinator and
// sent back to the sidecar, which is also where the transactions came from. Although there is a
// cycle in the producer-consumer flow (sidecar -> coordinator -> sidecar), this is not an issue.
// If the sidecar becomes bottlenecked and cannot receive the statuses quickly, the gRPC flow
// control will activate and slow down the whole system, allowing the sidecar to catch up.
func (w *serviceWorker) writeResults(ctx context.Context, batch *servicepb.TxStatusBatch) bool {
	if w.params.outgoingResults == nil {
		return true
	}
	return w.params.outgoingResults.write(ctx, batch)
}

// checkpointNodeToRelease removes the checkpoint's tracked node for the caller to release.
// It uses the transaction reference in the feedback because there is no status.
// If the node is no longer tracked, there is nothing to release.
func (w *serviceWorker) checkpointNodeToRelease(
	feedback *servicepb.CheckpointFeedback,
) *dependencygraph.TransactionNode {
	if feedback == nil || feedback.Ref == nil {
		return nil
	}
	node, ok := w.txBeingProcessed.LoadAndDelete(*servicepb.NewHeightFromTxRef(feedback.Ref))
	if !ok {
		logger.Debugf("Checkpoint TX [%s] for snapshot block [%d] is no longer tracked, so nothing to release",
			feedback.Ref.TxId, feedback.SnapshotBlockNumber)
		return nil
	}
	logger.Infof("Releasing the dependency-graph node of %s checkpoint TX [%s] for snapshot block [%d]",
		feedback.Signal, feedback.Ref.TxId, feedback.SnapshotBlockNumber)
	return node
}

func (w *serviceWorker) getTxsAndApplyResults(results []*servicepb.TxResult) (
	txsNode dependencygraph.TxNodeBatch, untrackedIdx []int,
) {
	txsNode = make(dependencygraph.TxNodeBatch, 0, len(results))
	for i, result := range results {
		txStatus := result.Status
		txNode, ok := w.txBeingProcessed.LoadAndDelete(*servicepb.NewHeightFromTxRef(txStatus.Ref))
		if !ok {
			untrackedIdx = append(untrackedIdx, i)
			continue
		}
		w.params.adaptor.ApplyResult(txNode, txStatus)
		txsNode = append(txsNode, txNode)
	}
	return txsNode, untrackedIdx
}

func (w *serviceWorker) addTxsBeingProcessed(txsNode dependencygraph.TxNodeBatch) {
	for _, txNode := range txsNode {
		// VCTx.Ref is always populated for both regular and rejected nodes, whereas
		// VerifierTx may be nil. Both refer to the same TxRef, so it is the safe key.
		w.txBeingProcessed.Store(*servicepb.NewHeightFromTxRef(txNode.VCTx.Ref), txNode)
	}
}

func (w *serviceWorker) recoverPendingTransactions(txQueue channel.Writer[dependencygraph.TxNodeBatch]) {
	pendingTxs := slices.Collect(w.txBeingProcessed.IterValues())
	w.txBeingProcessed.Clear()

	if len(pendingTxs) == 0 {
		return
	}

	promutil.AddToCounter(w.params.metrics.retriedTotal, len(pendingTxs))
	txQueue.Write(pendingTxs)
}
