/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"slices"

	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
)

type dispatchedTxBatch struct {
	nodes  dependencygraph.TxNodeBatch
	replay bool
}

// The dispatcher must accept retries even when the work queue is full.
// If it waits in a blocking write, a failed worker cannot hand off its
// retries. If no healthy worker can drain the queue, that worker cannot
// reconnect either. One select lets the dispatcher wait for queue space,
// receive retries, and respond to cancellation at the same time.
func dispatchTxBatches(
	ctx context.Context,
	fresh, retries <-chan dependencygraph.TxNodeBatch,
	work chan<- dispatchedTxBatch,
) {
	var pending []dispatchedTxBatch
	for ctx.Err() == nil {
		// A nil channel turns off its case in the select below. When no batch
		// is waiting, accept fresh work and leave the send case off because
		// there is nothing to send. When a batch is waiting, pause fresh input
		// so new work waits upstream, and try to send the oldest waiting batch.
		// Keep accepting retries in both cases so failed workers can reconnect.
		// Retries join the end of the waiting list; they do not skip queued work.
		input := fresh
		var output chan<- dispatchedTxBatch
		var next dispatchedTxBatch
		if len(pending) > 0 {
			input = nil
			output, next = work, pending[0]
		}

		select {
		case <-ctx.Done():
			return
		case batch, ok := <-input:
			if !ok {
				fresh = nil
				continue
			}
			pending = append(pending, dispatchedTxBatch{nodes: batch})
		case batch := <-retries:
			pending = append(pending, dispatchedTxBatch{nodes: batch, replay: true})
		case output <- next:
			// Delete clears the unused slice entry so it cannot keep a sent batch alive.
			pending = slices.Delete(pending, 0, 1)
		}
	}
}
