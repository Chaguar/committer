/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package dependencygraph

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConflictSetArrivalOrder(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		deps [][]int
	}{
		{name: "fan out", deps: [][]int{nil, {0}, {0}, {0}}},
		{name: "diamond", deps: [][]int{nil, {0}, {0}, {1, 2}}},
		{name: "multiple roots", deps: [][]int{nil, nil, {0, 1}}},
		{name: "chain", deps: [][]int{nil, {0}, {1}}},
		{name: "uneven branches", deps: [][]int{nil, {0}, {0}, {1}, {2, 3}}},
		{name: "singleton", deps: [][]int{nil}},
		{name: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := conflictSetWithDependencies(tc.deps)

			want := slices.Clone(f.txs)

			// Membership order must not determine execution order.
			slices.Reverse(f.txs)
			got := f.arrivalOrder()

			require.Equal(t, want, got)
			for i, tx := range want {
				require.Same(t, tx, f.txs[len(want)-1-i], "sorting must not mutate membership")
			}
		})
	}
}

func TestConflictSetExecutionLevels(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		deps [][]int
		want [][]int
	}{
		{name: "parallel children", deps: [][]int{nil, {0}, {0}, {0}}, want: [][]int{{0}, {1, 2, 3}}},
		{name: "diamond", deps: [][]int{nil, {0}, {0}, {1, 2}}, want: [][]int{{0}, {1, 2}, {3}}},
		{name: "multiple roots", deps: [][]int{nil, nil, {0, 1}}, want: [][]int{{0, 1}, {2}}},
		{name: "serial dependencies", deps: [][]int{nil, {0}, {1}}, want: [][]int{{0}, {1}, {2}}},
		{name: "uneven branches", deps: [][]int{nil, {0}, {0}, {1}, {2, 3}}, want: [][]int{{0}, {1, 2}, {3}, {4}}},
		// An independent later arrival may run before an earlier dependent transaction.
		{name: "later root", deps: [][]int{nil, {0}, nil, {1, 2}}, want: [][]int{{0, 2}, {1}, {3}}},
		{name: "duplicate edges", deps: [][]int{nil, {0, 0}}, want: [][]int{{0}, {1}}},
		{name: "singleton", deps: [][]int{nil}, want: [][]int{{0}}},
		{name: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := conflictSetWithDependencies(tc.deps)

			var want ExecutionLevels
			for _, indices := range tc.want {
				var level TxNodeBatch
				for _, index := range indices {
					level = append(level, f.txs[index])
				}
				want = append(want, level)
			}

			slices.Reverse(f.txs)
			membership := slices.Clone(f.txs)
			require.Equal(t, want, f.executionLevels())
			require.Equal(t, membership, f.txs, "level construction must not mutate membership")
		})
	}
}

func TestConflictSetExecutionLevelsOwnSlices(t *testing.T) {
	t.Parallel()

	f := conflictSetWithDependencies([][]int{nil, {0}, {0}, {1, 2}})
	want := ExecutionLevels{{f.txs[0]}, {f.txs[1], f.txs[2]}, {f.txs[3]}}

	for range 3 {
		got := f.executionLevels()
		require.Equal(t, want, got, "earlier output mutation must not affect later level construction")

		for i := range got {
			for j := range got[i] {
				require.Same(t, want[i][j], got[i][j])
				got[i][j] = nil
			}
			got[i] = nil
		}
	}
}

func BenchmarkConflictSetExecutionLevels(b *testing.B) {
	chainParents := make([]int, 999)
	for i := range chainParents {
		chainParents[i] = i
	}

	for _, tc := range []struct {
		name    string
		parents []int
		reverse bool
	}{
		{name: "fan out", parents: make([]int, 999)},
		{name: "chain", parents: chainParents},
		{name: "fan out reversed", parents: make([]int, 999), reverse: true},
		{name: "chain reversed", parents: chainParents, reverse: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			f := &conflictSet{txs: make(TxNodeBatch, 1000)}
			f.txs[0] = &TransactionNode{}
			for i, parent := range tc.parents {
				f.txs[i+1] = &TransactionNode{seq: uint64(i + 1), dependsOnTxs: TxNodeBatch{f.txs[parent]}}
			}

			if tc.reverse {
				slices.Reverse(f.txs)
			}

			b.ReportAllocs()
			for b.Loop() {
				f.executionLevels()
			}
		})
	}
}

func TestConflictSetAllocatesLinksOnDemand(t *testing.T) {
	t.Parallel()

	waiting := newConflictSet(&TransactionNode{})
	prerequisite := newConflictSet(&TransactionNode{})
	require.Nil(t, waiting.dependsOnConflictSets)
	require.Nil(t, waiting.dependentConflictSets)
	require.Nil(t, prerequisite.dependsOnConflictSets)
	require.Nil(t, prerequisite.dependentConflictSets)

	waiting.addDependency(prerequisite)
	require.Contains(t, waiting.dependsOnConflictSets, prerequisite)
	require.Contains(t, prerequisite.dependentConflictSets, waiting)
	require.Nil(t, waiting.dependentConflictSets)
	require.Nil(t, prerequisite.dependsOnConflictSets)

	waiting.addDependency(prerequisite)
	require.Len(t, waiting.dependsOnConflictSets, 1)
	require.Len(t, prerequisite.dependentConflictSets, 1)
}

func TestConflictSetAbsorb(t *testing.T) {
	t.Parallel()

	keys := makeTestKeys(t, 3)
	a := createTxNode(t, nil, [][]byte{keys[0]}, nil)
	b := createTxNode(t, nil, [][]byte{keys[1]}, nil)
	c := createTxNode(t, nil, [][]byte{keys[2]}, nil)

	inFlight := newConflictSet(c)
	inFlight.pending = 1

	fa := newConflictSet(a)
	fb := newConflictSet(b)
	fb.addDependency(inFlight)

	fa.absorb(fb)

	require.ElementsMatch(t, TxNodeBatch{a, b}, fa.txs)
	require.Same(t, fa, b.conflictSet)
	require.Contains(t, fa.dependsOnConflictSets, inFlight)
	require.Contains(t, inFlight.dependentConflictSets, fa)
	require.NotContains(t, inFlight.dependentConflictSets, fb)
}

func conflictSetWithDependencies(deps [][]int) *conflictSet {
	f := &conflictSet{}

	for i, prerequisites := range deps {
		tx := &TransactionNode{seq: uint64(i)}
		for _, dep := range prerequisites {
			tx.dependsOnTxs = append(tx.dependsOnTxs, f.txs[dep])
		}
		f.txs = append(f.txs, tx)
	}

	return f
}

// requireConflictSet checks membership, earlier prerequisite levels, and arrival order within each level.
func requireConflictSet(t *testing.T, got ExecutionLevels, want ...*TransactionNode) {
	t.Helper()

	members := slices.Concat(got...)
	require.ElementsMatch(t, want, members)

	levelOf := make(map[*TransactionNode]int, len(members))
	for i, level := range got {
		require.NotEmpty(t, level)
		for j, tx := range level {
			levelOf[tx] = i
			if j > 0 {
				require.Less(t, level[j-1].seq, tx.seq, "arrival order within a level must be preserved")
			}
		}
	}

	for _, tx := range members {
		for _, dep := range tx.dependsOnTxs {
			require.Contains(t, levelOf, dep)
			require.Less(t, levelOf[dep], levelOf[tx], "prerequisite must be in an earlier level")
		}
	}
}
