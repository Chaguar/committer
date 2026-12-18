/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"

	"github.com/Chaguar/committer/api/servicepb"
)

type txStatusQueue struct {
	ch chan *servicepb.TxStatusBatch
}

func newTxStatusQueue(size int) *txStatusQueue {
	return &txStatusQueue{
		ch: make(chan *servicepb.TxStatusBatch, size),
	}
}

func (q *txStatusQueue) write(ctx context.Context, batch *servicepb.TxStatusBatch) bool {
	if ctx.Err() != nil {
		return false
	}

	select {
	case <-ctx.Done():
		return false
	case q.ch <- batch:
		return true
	}
}

func (q *txStatusQueue) read(ctx context.Context) (*servicepb.TxStatusBatch, bool) {
	if ctx.Err() != nil {
		return nil, false
	}

	select {
	case <-ctx.Done():
		return nil, false
	case batch := <-q.ch:
		return batch, true
	}
}

// drain discards queued batches and returns the number of results discarded.
// It never blocks: it stops as soon as the queue is empty.
//
// This is used only while the sidecar stream is inactive (see
// Service.NoPendingTransactionProcessing). Discarding is safe because a status
// is produced by the VC only after the transaction has been durably committed to
// the state DB, and the sidecar recovers statuses from the DB (never from this
// queue). It is also necessary: the VC keeps producing statuses into this queue
// regardless of the stream, so without a drain a large backlog fills the queue,
// blocks the VC writers, and deadlocks the idle handshake.
//
// The caller must hold streamActive so that this does not race the queue's other
// reader, sendTxStatus.
func (q *txStatusQueue) drain() int32 {
	var discarded int32
	for {
		select {
		case batch := <-q.ch:
			discarded += txCount(batch)
		default:
			return discarded
		}
	}
}

func (q *txStatusQueue) len() int {
	return len(q.ch)
}

// txCount counts transactions reported by statuses or checkpoint feedback.
// Feedback represents one transaction with no status. Without counting it,
// numTxsInProgress would never reach zero and recovery would wait forever.
func txCount(batch *servicepb.TxStatusBatch) int32 {
	count := int32(len(batch.TxResult)) //nolint:gosec
	if batch.CheckpointFeedback != nil {
		count++
	}
	return count
}
