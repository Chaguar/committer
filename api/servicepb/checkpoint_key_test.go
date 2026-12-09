/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package servicepb_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
)

func TestCheckpointKeyCanonical(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		blockNum uint64
		key      []byte
	}{
		{name: "zero", key: []byte{0}},
		{name: "one", blockNum: 1, key: []byte{1, 1}},
		{name: "42", blockNum: 42, key: []byte{1, 42}},
		{name: "one byte maximum", blockNum: 255, key: []byte{1, 255}},
		{name: "two bytes", blockNum: 1 << 8, key: []byte{2, 1, 0}},
		{name: "three bytes", blockNum: 1 << 16, key: []byte{3, 1, 0, 0}},
		{name: "four bytes", blockNum: 1 << 24, key: []byte{4, 1, 0, 0, 0}},
		{name: "five bytes", blockNum: 1 << 32, key: []byte{5, 1, 0, 0, 0, 0}},
		{name: "six bytes", blockNum: 1 << 40, key: []byte{6, 1, 0, 0, 0, 0, 0}},
		{name: "seven bytes", blockNum: 1 << 48, key: []byte{7, 1, 0, 0, 0, 0, 0, 0}},
		{name: "eight bytes", blockNum: 1 << 56, key: []byte{8, 1, 0, 0, 0, 0, 0, 0, 0}},
		{name: "maximum", blockNum: ^uint64(0), key: []byte{8, 255, 255, 255, 255, 255, 255, 255, 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.key, servicepb.CheckpointKey(tc.blockNum))
			got, err := servicepb.BlockNumFromCheckpointKey(tc.key)
			require.NoError(t, err)
			require.Equal(t, tc.blockNum, got)
		})
	}
}

func TestBlockNumFromCheckpointKeyRejectsInvalidEncoding(t *testing.T) {
	t.Parallel()
	const (
		noncanonicalError = "non-canonical"
		decodeError       = "failed to decode block number"
	)
	for _, tc := range []struct {
		name          string
		key           []byte
		expectedError string
	}{
		{name: "padded zero", key: []byte{1, 0}, expectedError: noncanonicalError},
		{name: "padded 42", key: []byte{2, 0, 42}, expectedError: noncanonicalError},
		{name: "fully padded 42", key: []byte{8, 0, 0, 0, 0, 0, 0, 0, 42}, expectedError: noncanonicalError},
		{name: "padded 256", key: []byte{3, 0, 1, 0}, expectedError: noncanonicalError},
		{name: "empty", expectedError: decodeError},
		{name: "missing payload", key: []byte{2, 42}, expectedError: decodeError},
		{name: "oversized payload", key: []byte{9}, expectedError: decodeError},
		{name: "overlong prefix", key: []byte{0x81, 0, 42}, expectedError: decodeError},
		{name: "trailing bytes", key: []byte{1, 42, 0}, expectedError: "trailing bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := servicepb.BlockNumFromCheckpointKey(tc.key)
			require.ErrorContains(t, err, tc.expectedError)
		})
	}
}
