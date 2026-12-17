/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/common/ledger/blkstorage"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/integration/runner"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/utils/testsig"
)

var failureScenarios = [][]string{
	{"coordinator"},
	{"verifiers"},
	{"vcservices"},
	{"sidecar"},
	{"coordinator", "sidecar"},
	{"vcservices", "verifiers"},
	// We fail all four services, but we test the order too.
	// However, the order of vcservices and verifiers do not matter.
	{"coordinator", "vcservices", "verifiers", "sidecar"},
	{"verifiers", "vcservices", "coordinator", "sidecar"},
	{"sidecar", "vcservices", "verifiers", "coordinator"},
}

func TestCrashWhenIdle(t *testing.T) {
	t.Parallel()
	c := runner.NewRuntime(t, &runner.Config{
		NumVerifiers: 2,
		NumVCService: 2,
		// We use a single TX per block to ensure we always get "all" the expected TXs in one block.
		BlockSize:    1,
		BlockTimeout: 2 * time.Second,
		CrashTest:    true,
	})
	c.Start(t, runner.FullTxPath)
	c.CreateNamespacesAndCommit(t, "1")

	// Scenario:
	// 1. Submit one transaction and verify its commitment.
	// 2. Terminate one or more services (excluding the ordering service).
	// 3. Resubmit the same transaction to the ordering service while some services remain offline.
	// 4. Restart the terminated services and confirm that all transactions are processed successfully,
	//    with the client receiving duplicate transaction ID statuses.
	txs := [][]*applicationpb.TxNamespace{{{
		BlindWrites: []*applicationpb.Write{{
			Key: []byte("k1"),
		}},
	}}}

	i := 1
	t.Logf("\n%d. Send transactions before stopping services and verify their commitment.\n", i)
	addSignAndSendTransactions(t, c, txs, []committerpb.Status{committerpb.Status_COMMITTED})

	for _, serviceNames := range failureScenarios {
		services := strings.Join(serviceNames, "-")
		i++
		t.Logf("\n%d. Stop "+services+"\n", i)
		stopServices(t, c, serviceNames)

		i++
		t.Logf("\n%d. Send transactions after stopping "+services+"\n", i)
		txIDs := addSignAndSendTransactions(t, c, txs, nil)

		time.Sleep(10 * time.Second) // allow time for the transactions to reach orderer and create a block

		i++
		t.Logf("\n%d. Restart "+services+"\n", i)
		restartServices(t, c, serviceNames)

		i++
		t.Logf("\n%d. Ensure that the last block is committed after restarting "+services+"\n", i)
		c.ValidateExpectedResultsInCommittedBlock(t, &runner.ExpectedStatusInBlock{
			TxIDs:    txIDs,
			Statuses: []committerpb.Status{committerpb.Status_COMMITTED},
		})
	}
}

func addSignAndSendTransactions(
	t *testing.T, c *runner.CommitterRuntime, txs [][]*applicationpb.TxNamespace, expectedStatus []committerpb.Status,
) []string {
	t.Helper()
	for _, tx := range txs {
		for _, ns := range tx {
			ns.NsId = "1"
			ns.NsVersion = 0
		}
	}
	return c.MakeAndSendTransactionsToOrderer(t, txs, expectedStatus)
}

func TestCrashWhenNonIdle(t *testing.T) {
	t.Parallel()
	c := runner.NewRuntime(t, &runner.Config{
		NumVerifiers:      2,
		NumVCService:      2,
		BlockSize:         500,
		BlockTimeout:      120 * time.Second,
		LoadgenBlockLimit: 300,
		CrashTest:         true,
		// The limit of 300 with 500 transactions was chosen based on local/CI testing
		// to ensure that load is generated until all failure scenarios complete. There is
		// enough buffer here to ensure that the test would pass even on a faster server.
		// If we observe this limit to be problematic, we can determine a more appropriate limit:
		// run the load generator (loadgen) for a few seconds to observe the throughput,
		// use that throughput to calculate the required block limit and failure duration,
		// and then restart the runtime with the calculated limit. Even this approach may
		// not be accurate enough.
		// Note: In the code, we ensure new transactions are committed after executing all
		// failure scenarios, which should help to identify whether the current approach is adequate.
	})
	c.Start(t, runner.CommitterTxPathWithLoadGen)

	i := 0
	for _, serviceNames := range failureScenarios {
		services := strings.Join(serviceNames, "-")
		i++
		t.Logf("\n ==== %d. Stop "+services+" ==== \n ", i)
		stopServices(t, c, serviceNames)

		i++
		t.Logf("\n ==== %d. Restart "+services+" ==== \n", i)
		restartServices(t, c, serviceNames)
	}

	// After all failure scenarios are executed, we should ensure that
	// a few more transactions are being committed.
	ctx := t.Context()
	count := c.CountStatus(ctx, t, committerpb.Status_COMMITTED)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.Greater(ct, c.CountStatus(ctx, ct, committerpb.Status_COMMITTED), count)
	}, time.Minute, 1*time.Millisecond)

	// 1. Block 0 holds the config transaction.
	// 2. Block 1 holds namespace creation transaction.
	actualCountedBlocks := c.SystemConfig.LoadGenBlockLimit - 1  // block 0 is not counted in the limit
	totalTxs := c.SystemConfig.BlockSize*actualCountedBlocks + 2 // we add 2 txs (config tx and namespace tx).
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		curCount := c.CountStatus(ctx, ct, committerpb.Status_COMMITTED)
		require.EqualValues(ct, totalTxs, curCount)
	}, 5*time.Minute, 1*time.Second)
}

func TestSidecarRecoversTransactionFilter(t *testing.T) {
	t.Parallel()
	c := runner.NewRuntime(t, &runner.Config{})
	c.OrdererEnv.StartServers(t)
	c.Start(t, runner.CommitterTxPath)
	c.CreateNamespacesAndCommit(t, "1")

	// A well-formed request with an invalid endorsement still takes the snapshot
	// submission path and receives a durable status, without needing a database clone.
	makeSnapshot := func() *servicepb.LoadGenTx {
		return c.TxBuilder.MakeTx(&applicationpb.Tx{
			Namespaces:   []*applicationpb.TxNamespace{{NsId: committerpb.SnapshotNamespaceID}},
			Endorsements: testsig.CreateEndorsementsForThresholdRule([]byte("invalid")),
		})
	}
	makeRejection := func() *servicepb.LoadGenTx {
		return c.TxBuilder.MakeTx(&applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{NsId: "1"}}})
	}
	makeOrdinary := func(key string) *servicepb.LoadGenTx {
		return c.TxBuilder.MakeTx(&applicationpb.Tx{
			Namespaces: []*applicationpb.TxNamespace{{
				NsId:        "1",
				BlindWrites: []*applicationpb.Write{{Key: []byte(key)}},
			}},
		})
	}

	// Step 1: Submit complete blocks so an orderer timer cannot split the mixed fixture.
	t.Log("Step 1: Commit blocks live and capture transaction filters")
	ordinary := makeOrdinary("before-recovery")
	rejection := makeRejection()
	cases := []struct {
		name string
		txs  []*servicepb.LoadGenTx
		want []byte
	}{
		{
			name: "mixed",
			txs:  []*servicepb.LoadGenTx{ordinary, makeSnapshot(), rejection, rejection},
			want: []byte{
				byte(committerpb.Status_COMMITTED),
				byte(committerpb.Status_ABORTED_SIGNATURE_INVALID),
				byte(committerpb.Status_MALFORMED_NO_WRITES),
				byte(committerpb.Status_REJECTED_DUPLICATE_TX_ID),
			},
		},
		{
			name: "snapshot only",
			txs:  []*servicepb.LoadGenTx{makeSnapshot()},
			want: []byte{byte(committerpb.Status_ABORTED_SIGNATURE_INVALID)},
		},
		{
			name: "rejection only",
			txs:  []*servicepb.LoadGenTx{makeRejection()},
			want: []byte{byte(committerpb.Status_MALFORMED_NO_WRITES)},
		},
		{
			name: "locally finalized",
			txs:  []*servicepb.LoadGenTx{c.TxBuilder.MakeTxWithID("", &applicationpb.Tx{})},
			want: []byte{byte(committerpb.Status_MALFORMED_MISSING_TX_ID)},
		},
		{
			name: "cross-block duplicate",
			txs:  []*servicepb.LoadGenTx{ordinary},
			want: []byte{byte(committerpb.Status_REJECTED_DUPLICATE_TX_ID)},
		},
	}

	startBlockNum := c.NextExpectedBlockNumber
	nextBlockNum := startBlockNum + uint64(len(cases))
	liveFilters := make([][]byte, len(cases))
	for i, tc := range cases {
		blockNum := startBlockNum + uint64(i)
		block := workload.MapToOrdererBlock(blockNum, tc.txs)
		require.NoError(t, c.OrdererEnv.Orderer.SubmitBlock(t.Context(), block))
		liveFilters[i] = readTransactionFilter(t, c, blockNum)
		require.Equal(t, tc.want, liveFilters[i], "live %s block %d", tc.name, blockNum)
	}

	// Step 2: Wait for the durable watermark before resetting Sidecar. Without it,
	// the trailing blocks could be processed live instead of recovered.
	t.Log("Step 2: Wait for Coordinator to persist the next block number")
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		next, err := c.CoordinatorClient.GetNextBlockNumberToCommit(ctx, nil)
		require.NoError(ct, err)
		require.Equal(ct, nextBlockNum, next.GetNumber())
	}, 30*time.Second, 100*time.Millisecond)

	// Step 3: Keep VC state intact and rebuild the local transaction filters from it.
	t.Log("Step 3: Reset Sidecar's local store and compare recovered filters")
	c.Sidecar.Stop(t)
	require.NoError(t, blkstorage.ResetBlockStore(c.SystemConfig.LedgerPath))
	c.Sidecar.Restart(t)

	for i, tc := range cases {
		blockNum := startBlockNum + uint64(i)
		recovered := readTransactionFilter(t, c, blockNum)
		require.Equal(t, liveFilters[i], recovered, "recovered %s block %d", tc.name, blockNum)
	}

	// Step 4: Verify recovery hands off to live processing at the next block.
	t.Log("Step 4: Commit the next block after recovery")
	block := workload.MapToOrdererBlock(nextBlockNum, []*servicepb.LoadGenTx{makeOrdinary("after-recovery")})
	require.NoError(t, c.OrdererEnv.Orderer.SubmitBlock(t.Context(), block))
	require.Equal(t, []byte{byte(committerpb.Status_COMMITTED)}, readTransactionFilter(t, c, nextBlockNum))
}

func stopServices(t *testing.T, c *runner.CommitterRuntime, serviceNames []string) {
	t.Helper()
	for _, s := range serviceNames {
		switch s {
		case "coordinator":
			c.Coordinator.Stop(t)
		case "verifiers":
			for _, verifier := range c.Verifier {
				verifier.Stop(t)
			}
		case "vcservices":
			for _, vcservice := range c.VcService {
				vcservice.Stop(t)
			}
		case "sidecar":
			c.Sidecar.Stop(t)
		}
		time.Sleep(2 * time.Second) // between stop, wait for a few seconds.
	}
}

func restartServices(t *testing.T, c *runner.CommitterRuntime, serviceNames []string) {
	t.Helper()
	for _, s := range serviceNames {
		switch s {
		case "coordinator":
			c.Coordinator.Restart(t)
		case "verifiers":
			for _, verifier := range c.Verifier {
				verifier.Restart(t)
			}
		case "vcservices":
			for _, vcservice := range c.VcService {
				vcservice.Restart(t)
			}
		case "sidecar":
			c.Sidecar.Restart(t)
		}
		time.Sleep(2 * time.Second) // between restart, wait for a few seconds.
	}
}

func readTransactionFilter(t *testing.T, c *runner.CommitterRuntime, number uint64) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var filter []byte
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		block, err := c.NotifyClient.GetBlockByNumber(ctx, &committerpb.BlockNumber{Number: number})
		require.NoError(ct, err)
		require.Greater(ct, len(block.GetMetadata().GetMetadata()), int(common.BlockMetadataIndex_TRANSACTIONS_FILTER))
		filter = block.Metadata.Metadata[common.BlockMetadataIndex_TRANSACTIONS_FILTER]
	}, 30*time.Second, 100*time.Millisecond, "block %d not available", number)
	return filter
}
