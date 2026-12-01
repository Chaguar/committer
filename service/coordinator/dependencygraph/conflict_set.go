/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package dependencygraph

import (
	"cmp"
	"slices"
)

// conflictSet groups transactions connected by read-write, write-read, or write-write conflicts.
// A chain of conflicts can connect members that share no key with each other.
// Waiting sets can grow and merge. Sent sets keep the same members until all are reported completed.
// Sets never overlap. dependsOnTxs only links members of one set.
// Dependencies on sent sets are tracked via dependsOnConflictSets and dependentConflictSets.
type conflictSet struct {
	// txs holds the members independently of the consumer-owned output slice.
	txs TxNodeBatch
	// pending counts unreported members after emission; zero before emission and after completion.
	pending int
	// dependentTxCount is the number of members counted in the dependent
	// transactions gauge. It is subtracted from the gauge on emit.
	dependentTxCount int
	// dependsOnConflictSets holds the in-flight conflict sets this waiting conflict set waits for.
	// The conflict set is emitted once dependsOnConflictSets becomes empty.
	dependsOnConflictSets map[*conflictSet]struct{}
	// dependentConflictSets holds the waiting conflict sets that wait for this in-flight conflict set.
	dependentConflictSets map[*conflictSet]struct{}
}

func newConflictSet(tx *TransactionNode) *conflictSet {
	f := &conflictSet{txs: TxNodeBatch{tx}}

	tx.conflictSet = f

	return f
}

// absorb moves all members and dependencies of the waiting conflict set other into f.
// After this call, other is no longer referenced by any transaction or dependency.
func (f *conflictSet) absorb(other *conflictSet) {
	for _, tx := range other.txs {
		tx.conflictSet = f
	}
	f.txs = append(f.txs, other.txs...)
	f.dependentTxCount += other.dependentTxCount

	for prerequisite := range other.dependsOnConflictSets {
		delete(prerequisite.dependentConflictSets, other)
		f.addDependency(prerequisite)
	}
}

// addDependency links a waiting set to an in-flight prerequisite.
func (f *conflictSet) addDependency(prerequisite *conflictSet) {
	// Sets without inter-set dependencies need neither map.
	if f.dependsOnConflictSets == nil {
		f.dependsOnConflictSets = make(map[*conflictSet]struct{})
	}
	if prerequisite.dependentConflictSets == nil {
		prerequisite.dependentConflictSets = make(map[*conflictSet]struct{})
	}

	f.dependsOnConflictSets[prerequisite] = struct{}{}
	prerequisite.dependentConflictSets[f] = struct{}{}
}

// executionLevels puts each transaction after the latest level of its prerequisites.
// Arrival order is topological, so every prerequisite's level is already known.
// Output slices are separate from membership; transaction nodes remain shared.
func (f *conflictSet) executionLevels() ExecutionLevels {
	levelOf := make(map[*TransactionNode]int, len(f.txs))
	var levels ExecutionLevels

	for _, tx := range f.arrivalOrder() {
		level := 0
		for _, dep := range tx.dependsOnTxs {
			level = max(level, levelOf[dep]+1)
		}

		if level == len(levels) {
			levels = append(levels, nil)
		}

		levels[level] = append(levels[level], tx)
		levelOf[tx] = level
	}

	return levels
}

// arrivalOrder is topological because every dependency points to an earlier arrival.
// Merging can scramble membership order, so order a consumer-owned copy by sequence.
func (f *conflictSet) arrivalOrder() TxNodeBatch {
	sorted := slices.Clone(f.txs)
	slices.SortFunc(sorted, func(a, b *TransactionNode) int { return cmp.Compare(a.seq, b.seq) })

	return sorted
}
