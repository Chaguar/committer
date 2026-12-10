/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package servicepb

import (
	"bytes"
	"crypto/sha256"
	"fmt"

	"github.com/cockroachdb/errors"

	"github.com/Chaguar/committer/utils"
)

// CheckpointAbortValue is the value used to abort a snapshot instead of confirming its digest.
// It cannot match a SHA-256 digest because it is shorter than 32 bytes.
const CheckpointAbortValue = "abort"

// IsValidCheckpointValue reports whether value is exactly "abort" or 32 bytes long.
func IsValidCheckpointValue(value []byte) bool {
	return string(value) == CheckpointAbortValue || len(value) == sha256.Size
}

// CheckpointKey returns the canonical `_checkpoint` key for a snapshot at blockNum.
// A block has at most one snapshot, so the key needs no transaction number.
// The encoded keys sort in block-number order.
func CheckpointKey(blockNum uint64) []byte {
	return utils.EncodeOrderPreservingVarUint64(blockNum)
}

// BlockNumFromCheckpointKey returns the snapshot block number from a checkpoint key.
// It requires the canonical encoding so raw-key ordering agrees with snapshot identity.
func BlockNumFromCheckpointKey(key []byte) (uint64, error) {
	blockNum, n, err := utils.DecodeOrderPreservingVarUint64(key)
	if err != nil {
		return 0, fmt.Errorf("failed to decode block number from checkpoint key [%v]: %w", key, err)
	}
	if n != len(key) {
		return 0, fmt.Errorf("checkpoint key [%v] has %d trailing bytes after the block number",
			key, len(key)-n)
	}
	if !bytes.Equal(key, CheckpointKey(blockNum)) {
		return 0, errors.Newf("checkpoint key [%v] has a non-canonical block number encoding", key)
	}
	return blockNum, nil
}
