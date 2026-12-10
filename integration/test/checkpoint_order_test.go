/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/integration/runner"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/service/vc"
	"github.com/Chaguar/committer/utils/statedb"
	"github.com/Chaguar/committer/utils/test"
)

// TestCheckpointOrderAcrossHold verifies that local hash readiness cannot change the committed
// winner of a digest followed by an abort in the same ordered block.
func TestCheckpointOrderAcrossHold(t *testing.T) {
	// The override is inherited by the Sidecar subprocess, so the parent test cannot run in parallel.
	t.Setenv("SC_SIDECAR_CHECKPOINT_HOLD_RETRY_INTERVAL", "2s")
	for _, tc := range []struct {
		name    string
		delayed bool
	}{
		{name: "hash ready"},
		{name: "hash delayed", delayed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkCheckpointOrder(t, tc.delayed)
		})
	}
}

func checkCheckpointOrder(t *testing.T, delayed bool) { //nolint:revive // Table varies only hash availability.
	t.Helper()
	// Step 1: Keep the ordered input fixed and vary only when the local hash becomes available.
	t.Log("Step 1: Seed a snapshot and start the real transaction pipeline")
	c := runner.NewRuntime(t, &runner.Config{BlockSize: 2, BlockTimeout: 2 * time.Second})
	ref := committerpb.NewTxRef("checkpoint-order-snapshot", 0, 1)
	hash := sha256.Sum256([]byte("checkpoint order"))
	key := servicepb.CheckpointKey(ref.BlockNum)
	c.DBEnv.SeedSnapshotRecord(t, vc.SnapshotFixture{Ref: ref, Status: committerpb.SnapshotState_IN_PROGRESS})
	cfg := c.DBEnv.DBConf
	pool, err := statedb.NewPool(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	state := statedb.NewSnapshotStateManager(pool, cfg.Retry)
	hashReady := statedb.SnapshotUpdate{Status: committerpb.SnapshotState_COMPLETED, Digest: hash[:]}
	if !delayed {
		require.NoError(t, state.Update(t.Context(), ref, hashReady))
	}
	// The system namespace uses the channel's MSP endorsement policy.
	policy := c.SystemConfig.Policy
	policy.NamespacePolicies[committerpb.CheckpointNamespaceID] = &workload.Policy{Scheme: workload.PolicySchemeMSP}
	c.TxBuilder, err = workload.NewTxBuilderFromPolicy(policy, nil)
	require.NoError(t, err)
	c.Start(t, runner.FullTxPath)

	// Step 2: In the delayed case, wait for HOLD before publishing the hash.
	t.Log("Step 2: Order digest then abort for the same key")
	txs := []*servicepb.LoadGenTx{
		buildCheckpointOrderTx(c.TxBuilder, key, hash[:]),
		buildCheckpointOrderTx(c.TxBuilder, key, []byte(servicepb.CheckpointAbortValue)),
	}
	txIDs := c.SendTransactionsToOrderer(t, txs, nil)
	if delayed {
		waitForCheckpointHold(t, c)
		require.Empty(t, c.DBEnv.FetchKeys(t, committerpb.CheckpointNamespaceID, [][]byte{key}))
		require.NoError(t, state.Update(t.Context(), ref, hashReady))
	}

	// Step 3: Both hash timings must produce the same persisted outcome.
	t.Log("Step 3: Check both durable statuses, the checkpoint row, and terminal snapshot state")
	c.ValidateExpectedResultsInCommittedBlock(t, &runner.ExpectedStatusInBlock{
		TxIDs: txIDs,
		Statuses: []committerpb.Status{
			committerpb.Status_COMMITTED, committerpb.Status_REJECTED_CHECKPOINT_NO_SUCH_SNAPSHOT,
		},
	})
	rows := c.DBEnv.FetchKeys(t, committerpb.CheckpointNamespaceID, [][]byte{key})
	require.Equal(t, &vc.ValueVersion{Value: hash[:], Version: 0}, rows[string(key)])
	snapshot, ok := c.DBEnv.ReadSnapshotRecord(t.Context(), ref.TxId)
	require.True(t, ok)
	require.Equal(t, committerpb.SnapshotState_CHECKPOINTED, snapshot.State.Status)
	require.Equal(t, hash[:], snapshot.State.Hash)
}

func buildCheckpointOrderTx(txb *workload.TxBuilder, key, value []byte) *servicepb.LoadGenTx {
	return txb.MakeTx(&applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{
		NsId:       committerpb.CheckpointNamespaceID,
		ReadWrites: []*applicationpb.ReadWrite{{Key: key, Value: value}},
	}}})
}

func waitForCheckpointHold(t *testing.T, c *runner.CommitterRuntime) {
	t.Helper()
	metric := test.GetMetricValueParameters{
		MetricsConnectionParameters: test.NewMetricsConnectionParameters(
			t, c.SystemConfig.ClientTLS, c.SystemConfig.Services.Sidecar.HTTPEndpoint,
		),
		MetricName: "sidecar_relay_checkpoint_holds_total",
	}
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.Positive(ct, test.GetCounterOrGaugeValueFromURL(ct, metric))
	}, 15*time.Second, 50*time.Millisecond, "VC must HOLD before the test publishes the delayed hash")
}
