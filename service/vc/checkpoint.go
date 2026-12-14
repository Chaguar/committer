/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vc

import (
	"bytes"
	"context"
	"fmt"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/cockroachdb/errors"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/utils/statedb"
)

// checkpointTx holds a digest checkpoint or a snapshot abort.
// ref identifies the checkpoint transaction, not the snapshot.
type checkpointTx struct {
	txID             TxID
	ref              *committerpb.TxRef
	snapshotBlockNum uint64
	value            []byte
}

// checkpointVerdict holds the result of verifying a checkpoint transaction:
//   - rejectStatus rejects missing/different snapshots, and snapshots
//     already marked CHECKPOINTED or ABORTED.
//   - feedback requests HOLD if the local hash is missing, or HALT if the hashes differ.
//   - Both fields are unset for a matching digest checkpoint or a valid snapshot abort.
//
// Bad input must not halt intake. Otherwise, an authorized submitter could stop the
// committer by naming a block that has no snapshot.
type checkpointVerdict struct {
	rejectStatus committerpb.Status
	feedback     *servicepb.CheckpointFeedback
}

// validateCheckpoints rejects stale candidates and verifies at most one checkpoint for commit.
func (d *database) validateCheckpoints(
	ctx context.Context, vTx *validatedTransactions, candidates map[TxID]*checkpointTx,
) error {
	cp, state, err := d.selectCheckpoint(ctx, vTx, candidates)
	if err != nil || cp == nil {
		return err
	}

	verdict, err := d.verifyCheckpoint(ctx, cp, state)
	if err != nil {
		return err
	}
	switch {
	case verdict.rejectStatus != committerpb.Status_STATUS_UNSPECIFIED:
		vTx.updateInvalidTxs([]TxID{cp.txID}, verdict.rejectStatus)
	case verdict.feedback != nil:
		delete(vTx.newWrites, cp.txID)
		vTx.checkpointFeedback = verdict.feedback
	default:
		vTx.checkpoint = cp
	}
	return nil
}

// selectCheckpoint checks only candidates that can still commit. MVCC failures already
// have a verdict, and replays keep their saved outcomes through commit's duplicate handling.
// Checking replays against today's snapshot could incorrectly reject them or emit feedback.
// Use one snapshot read for the remaining candidates so each height is judged against the same state.
func (d *database) selectCheckpoint(
	ctx context.Context, vTx *validatedTransactions, candidates map[TxID]*checkpointTx,
) (*checkpointTx, *committerpb.SnapshotState, error) {
	txIDs := make([][]byte, 0, len(candidates))
	for id := range candidates {
		if _, ok := vTx.newWrites[id]; !ok {
			delete(candidates, id)
			continue
		}
		txIDs = append(txIDs, []byte(id))
	}
	if len(txIDs) == 0 {
		return nil, nil, nil
	}
	rows, err := d.readStatusWithHeight(ctx, txIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read checkpoint transaction statuses: %w", err)
	}
	for _, row := range rows {
		delete(candidates, TxID(row.Ref.TxId))
	}
	if len(candidates) == 0 {
		return nil, nil, nil
	}

	state, err := d.snapshotState.ReadLatest(ctx)
	if err != nil {
		return nil, nil, err
	}
	cp, err := checkpointForOpenSnapshot(vTx, candidates, state)
	return cp, state, err
}

func checkpointForOpenSnapshot(
	vTx *validatedTransactions, candidates map[TxID]*checkpointTx, state *committerpb.SnapshotState,
) (*checkpointTx, error) {
	var selected *checkpointTx
	for id, cp := range candidates {
		if !targetsOpenSnapshot(cp, state) {
			logCheckpointRejection(cp, state)
			vTx.updateInvalidTxs([]TxID{id}, committerpb.Status_REJECTED_CHECKPOINT_NO_SUCH_SNAPSHOT)
			continue
		}
		if selected != nil {
			// The coordinator orders identical keys; never choose a candidate by map iteration order.
			return nil, errors.Newf("multiple eligible checkpoints for snapshot block %d", cp.snapshotBlockNum)
		}
		selected = cp
	}
	return selected, nil
}

// verifyCheckpoint checks a digest against the selected snapshot. Abort does not attest to a hash.
func (d *database) verifyCheckpoint(
	ctx context.Context, cp *checkpointTx, state *committerpb.SnapshotState,
) (checkpointVerdict, error) {
	switch {
	case !targetsOpenSnapshot(cp, state):
		logCheckpointRejection(cp, state)
		return checkpointVerdict{rejectStatus: committerpb.Status_REJECTED_CHECKPOINT_NO_SUCH_SNAPSHOT}, nil
	case cp.terminalStatus() == committerpb.SnapshotState_ABORTED:
		return checkpointVerdict{}, nil
	case len(state.Hash) == 0:
		logger.Warnf("Holding checkpoint TX [%s]: local hash for block [%d] is still computing (status %s)",
			cp.txID, cp.snapshotBlockNum, state.Status)
		return checkpointVerdict{feedback: cp.feedback(servicepb.CheckpointFeedback_HOLD, "")}, nil
	case bytes.Equal(state.Hash, cp.value):
		return checkpointVerdict{}, nil
	default:
		return d.haltOnCheckpointDivergence(ctx, cp, state, fmt.Sprintf(
			"local snapshot hash %x for block %d does not match the checkpoint hash %x",
			state.Hash, cp.snapshotBlockNum, cp.value,
		))
	}
}

// haltOnCheckpointDivergence saves the mismatch reason without changing the lifecycle status.
func (d *database) haltOnCheckpointDivergence(
	ctx context.Context, cp *checkpointTx, state *committerpb.SnapshotState, reason string,
) (checkpointVerdict, error) {
	// An abort or checkpoint may commit after we read this snapshot. Saving the
	// diagnostic with the old status could undo that change. ExpectedStatus checks
	// the locked record and refuses the write if its status has changed.
	if err := d.snapshotState.Update(ctx, state.TxRef, statedb.SnapshotUpdate{
		Status: state.Status, ErrMsg: reason,
		ExpectedStatus: []committerpb.SnapshotState_Status{state.Status},
	}); err != nil {
		if errors.Is(err, statedb.ErrUnexpectedSnapshotStatus) {
			// Check the current snapshot again instead of sending an outdated HALT.
			// For example, an aborted snapshot now requires rejection, not HALT.
			latest, readErr := d.snapshotState.ReadLatest(ctx)
			if readErr != nil {
				return checkpointVerdict{}, readErr
			}
			return d.verifyCheckpoint(ctx, cp, latest)
		}
		return checkpointVerdict{}, fmt.Errorf(
			"failed to record the checkpoint divergence for block %d: %w", cp.snapshotBlockNum, err,
		)
	}
	logger.Errorf("Halting on checkpoint TX [%s] for block [%d]: %s", cp.txID, cp.snapshotBlockNum, reason)
	return checkpointVerdict{feedback: cp.feedback(servicepb.CheckpointFeedback_HALT, reason)}, nil
}

func (cp *checkpointTx) terminalStatus() committerpb.SnapshotState_Status {
	if string(cp.value) == servicepb.CheckpointAbortValue {
		return committerpb.SnapshotState_ABORTED
	}
	return committerpb.SnapshotState_CHECKPOINTED
}

// feedback identifies the checkpoint and tells the sidecar whether to wait or stop.
func (cp *checkpointTx) feedback(
	signal servicepb.CheckpointFeedback_Signal, reason string,
) *servicepb.CheckpointFeedback {
	return &servicepb.CheckpointFeedback{
		Signal:              signal,
		Ref:                 cp.ref,
		SnapshotBlockNumber: cp.snapshotBlockNum,
		Reason:              reason,
	}
}

func targetsOpenSnapshot(cp *checkpointTx, state *committerpb.SnapshotState) bool {
	return state != nil && state.TxRef != nil && state.TxRef.BlockNum == cp.snapshotBlockNum &&
		state.Status != committerpb.SnapshotState_CHECKPOINTED && state.Status != committerpb.SnapshotState_ABORTED
}

func logCheckpointRejection(cp *checkpointTx, state *committerpb.SnapshotState) {
	switch {
	case state == nil || state.TxRef == nil:
		logger.Warnf("Rejecting checkpoint TX [%s] for block [%d]: no snapshot record exists to close",
			cp.txID, cp.snapshotBlockNum)
	case state.TxRef.BlockNum != cp.snapshotBlockNum:
		logger.Warnf("Rejecting checkpoint TX [%s] for block [%d]: latest snapshot is at block [%d] (status %s)",
			cp.txID, cp.snapshotBlockNum, state.TxRef.BlockNum, state.Status)
	default:
		logger.Warnf("Rejecting checkpoint TX [%s] for block [%d]: snapshot is already %s",
			cp.txID, cp.snapshotBlockNum, state.Status)
	}
}
