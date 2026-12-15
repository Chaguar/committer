/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
	"github.com/Chaguar/committer/utils/channel"
)

func TestDispatchTxBatchesAcceptsRetriesWhileOutputIsFull(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		fresh := make(chan dependencygraph.TxNodeBatch, 1)
		retries := make(chan dependencygraph.TxNodeBatch)
		work := make(chan dispatchedTxBatch, 1)
		buffered := dispatchTestBatch("buffered", 0)
		first := dispatchTestBatch("fresh-first", 1)
		second := dispatchTestBatch("fresh-second", 2)
		retry := dispatchTestBatch("retry", 3)
		work <- dispatchedTxBatch{nodes: buffered}
		fresh <- first
		go dispatchTxBatches(ctx, fresh, retries, work)
		synctest.Wait()
		require.Empty(t, fresh)

		fresh <- second
		require.True(t, channel.NewWriter(ctx, retries).WriteWithTimeout(retry, time.Second),
			"retry handoff waited for a worker to drain the full output")
		require.Len(t, fresh, 1, "dispatcher must stop taking fresh work while output is full")

		for _, want := range []dispatchedTxBatch{
			{nodes: buffered}, {nodes: first}, {nodes: retry, replay: true}, {nodes: second},
		} {
			got, ok := channel.NewReader(ctx, work).ReadWithTimeout(time.Second)
			require.True(t, ok)
			require.Equal(t, want, got)
		}
	})
}

func TestDispatchTxBatchesCancelsWithPendingWork(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		fresh := make(chan dependencygraph.TxNodeBatch)
		retries := make(chan dependencygraph.TxNodeBatch)
		work := make(chan dispatchedTxBatch) // No worker draining output.
		done := channel.NewReady()
		go func() {
			defer done.SignalReady()
			dispatchTxBatches(ctx, fresh, retries, work)
		}()

		require.True(t, channel.NewWriter(ctx, retries).WriteWithTimeout(dispatchTestBatch("retry", 0), time.Second))
		synctest.Wait()
		cancel()
		waitCtx, waitCancel := context.WithTimeout(t.Context(), time.Second)
		defer waitCancel()
		require.True(t, done.WaitForReady(waitCtx))
	})
}

func TestDispatchTxBatchesReleasesDrainedBatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		fresh := make(chan dependencygraph.TxNodeBatch, 1)
		retries := make(chan dependencygraph.TxNodeBatch)
		work := make(chan dispatchedTxBatch)
		batch := dispatchTestBatch("fresh", 0)
		node := weak.Make(batch[0])
		fresh <- batch
		go dispatchTxBatches(ctx, fresh, retries, work)
		synctest.Wait()

		// Queue a retry behind the fresh batch so draining exercises a list with two batches.
		require.True(t, channel.NewWriter(ctx, retries).WriteWithTimeout(dispatchTestBatch("retry", 1), time.Second))
		reader := channel.NewReader(ctx, work)
		for range 2 {
			_, ok := reader.ReadWithTimeout(time.Second)
			require.True(t, ok)
		}
		synctest.Wait()

		runtime.GC()
		require.Nil(t, node.Value(), "idle dispatcher still holds the drained batch")
	})
}

func dispatchTestBatch(id string, index uint32) dependencygraph.TxNodeBatch {
	return dependencygraph.TxNodeBatch{recoveryTestNode(id, index, nil)}
}
