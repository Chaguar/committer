/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package adapters

import (
	"testing"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/loadgen/metrics"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
)

// sendPathGenBatch is BenchmarkGenTx's batch size.
const sendPathGenBatch = 4096

// BenchmarkSubmitPath measures the rate sendBlocks can offer with a sender that does nothing: generation
// plus the adapter's block mapping, TX ID extraction and send metrics. MapToOrdererBlock hashes every
// envelope, so it is the costliest mapper and the result bounds the mapping cost of every adapter.
// The settings are BenchmarkGenTx's at 128 workers; a rate below BenchmarkGenTx/<scheme>/workers-128
// means the single mapping goroutine, not signing, caps what the load generator can offer.
func BenchmarkSubmitPath(b *testing.B) {
	flogging.ActivateSpec("fatal")
	noOpSender := func(*common.Block) error { return nil }
	for _, scheme := range signature.AllSchemes {
		b.Run(scheme, func(b *testing.B) {
			// Time at least 20 blocks: one ML-DSA round of b.N already outlasts the benchtime, so b.N would
			// stay under two blocks and the run would be the start-up and overshoot.
			const blockSize = 10_000
			n := max(uint64(b.N), 20*blockSize) //nolint:gosec // int -> uint64.
			adapter, stream := newSendPathBench(b, scheme, blockSize, n)
			sendN := func(n uint64) uint64 {
				sentBefore := setSendLimit(adapter, n)
				require.NoError(b, sendBlocks(b.Context(), adapter, stream, workload.MapToOrdererBlock, noOpSender))
				return adapter.res.Metrics.GetState().TransactionsSent - sentBefore
			}

			// Warm up with one batch from every worker, as BenchmarkGenTx does, so the timer excludes startup.
			sendN(uint64(adapter.res.Profile.Workers) * sendPathGenBatch)
			// Wait for the queue to fill, so the timed run measures the send path rather than signing.
			require.Eventually(b, stream.TxStream.QueueFull, 5*time.Minute, 10*time.Millisecond)
			b.ResetTimer()
			reportSentRate(b, sendN(n))
		})
	}
}

// newSendPathBench starts a stream with BenchmarkGenTx's settings at 128 workers, with blocks of up
// to blockSize, and an adapter that reads it. The stream's queue holds at least n transactions, so a
// timed run of n sends transactions already signed once the queue is full.
func newSendPathBench(
	b *testing.B, scheme signature.Scheme, blockSize, n uint64,
) (*commonAdapter, *workload.StreamWithSetup) {
	b.Helper()
	profile := workload.DefaultProfileWithScheme(128, scheme)
	profile.Block.MaxSize = blockSize
	streamOptions := &workload.StreamOptions{
		BuffersSize: max(100, int(n/sendPathGenBatch)+1), //nolint:gosec // uint64 -> int.
		GenBatch:    sendPathGenBatch,
	}

	txCounter := workload.NewTxCounter(profile.Transaction)
	txStream, err := workload.NewTxStream(profile, streamOptions, txCounter)
	require.NoError(b, err)
	test.RunServiceForTest(b.Context(), b, txStream.Run, nil)

	adapter := &commonAdapter{res: &ClientResources{
		Metrics: metrics.NewLoadgenServiceMetrics(&metrics.Config{}, txCounter, txStream),
		Profile: profile,
		// A one-block mapping queue: blocks mapped ahead of the limit are work the rate does not count.
		Stream: &workload.StreamOptions{BuffersSize: 1},
		Limit:  &GenerateLimit{},
	}}
	return adapter, &workload.StreamWithSetup{TxStream: txStream}
}

// setSendLimit lets the adapter send n more transactions and returns the count sent so far.
func setSendLimit(adapter *commonAdapter, n uint64) uint64 {
	sentBefore := adapter.res.Metrics.GetState().TransactionsSent
	adapter.res.Limit.Transactions = sentBefore + n
	return sentBefore
}

// reportSentRate stops the timer and reports the rate of the transactions sent. It uses the sent
// count, not b.N: the limit is checked per block, so a run can overshoot it.
func reportSentRate(b *testing.B, sent uint64) {
	b.Helper()
	b.StopTimer()
	test.ReportTxPerSecond(b, int(sent)) //nolint:gosec // uint64 -> int.
}
