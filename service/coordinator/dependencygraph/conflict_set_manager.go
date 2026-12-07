/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package dependencygraph

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/Chaguar/committer/utils"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/monitoring"
	"github.com/Chaguar/committer/utils/monitoring/promutil"
)

type (
	// ExecutionLevels holds the execution levels of one conflict set.
	// Transactions within a level may run in parallel. Finish every transaction
	// in a level before starting the next level.
	ExecutionLevels []TxNodeBatch

	// ConflictSetManager groups transactions that share keys when at least one writes them.
	// A chain of shared keys can connect members that share no key with each other.
	// Each set contains ordered execution levels. Transactions in one level may run in parallel.
	// Finish each level before starting the next. Separate sets may run concurrently.
	// A transaction depending on a sent set waits until every member is reported completed.
	ConflictSetManager struct {
		localDepConstructor   *localDependencyConstructor
		conflictSetDepManager *conflictSetDependencyManager
		parameters            *ConflictSetParameters
	}

	// ConflictSetParameters holds the configuration for the conflict set dependency manager.
	ConflictSetParameters struct {
		// IncomingTxs is the channel for the manager to receive incoming transactions.
		// Batch IDs must start at 1 and increase by 1 without gaps or repeats.
		// For example, batch 3 waits for batch 2; starting at 0 blocks processing.
		// List each (namespace, key) at most once across ReadsOnly, BlindWrites, and ReadWrites.
		// Put keys that are both read and written in ReadWrites. Do not repeat implicit policy reads.
		// A transaction must not write data in a namespace and update that same namespace's policy.
		IncomingTxs <-chan *TransactionBatch
		// OutgoingDepFreeConflictSets sends sets ready for the consumer to process.
		// Each set contains ordered levels. Transactions in one level may run in parallel.
		// Finish every member of a level before starting the next level. Separate sets may
		// run concurrently. Within a level, transactions follow batch-ID order, then their
		// positions within each batch. Block and transaction numbers do not affect this order.
		// Completion timing can change which transactions form a set.
		// The consumer owns the list of sets, each set's level list, and each level's
		// transaction list. It may modify or reuse them. Nodes remain shared with the manager.
		OutgoingDepFreeConflictSets chan<- []ExecutionLevels
		// IncomingCompletedTxs receives transactions the consumer has finished processing.
		// Report each member of a received set once, whether processing succeeded or failed.
		// Report only when its outcome is final and dependent transactions may safely run.
		// Use the same *TransactionNode pointers received from OutgoingDepFreeConflictSets.
		// A report may contain part of one level, several levels, or members of several sets,
		// in any order.
		// The manager releases a set's slots and lets dependent sets run only after all
		// its members have been reported. Duplicate reports and reports for rejected nodes
		// or sets still waiting for dependencies are ignored.
		IncomingCompletedTxs <-chan TxNodeBatch
		// NumOfLocalDepConstructors defines the number of local dependency constructors.
		// It must be positive. With zero, no workers read IncomingTxs and no error is reported.
		NumOfLocalDepConstructors int
		// WaitingTxsLimit limits admitted transactions whose sets have not completed.
		// It must be positive. Zero blocks admission without an error.
		// A whole batch is admitted when at least one slot is free, so the count can
		// exceed this limit by at most the batch size minus one. Queued input is extra.
		WaitingTxsLimit int
		// PrometheusMetricsProvider is the provider for Prometheus metrics.
		PrometheusMetricsProvider *monitoring.Provider
	}

	// conflictSetDependencyManager groups transactions into conflict sets and decides when each
	// conflict set is emitted and when it is complete.
	conflictSetDependencyManager struct {
		incomingTxsNode      <-chan *transactionNodeBatch
		outgoingConflictSets chan<- []ExecutionLevels
		completedTxsNode     <-chan TxNodeBatch

		// mu protects detector, ready, seq, active, and every set and its members' conflictSet fields.
		mu sync.Mutex
		// detector holds the reads and writes of every transaction that is not part of
		// a completed conflict set.
		detector *dependencyDetector
		// ready holds emitted conflict sets not yet written to outgoingConflictSets.
		ready []ExecutionLevels
		// active holds emission times until every member validates, including queued output.
		active map[*conflictSet]time.Time
		// seq assigns transaction order after the local constructor orders batches by ID.
		seq uint64
		// wakeup coalesces notifications; ready holds all work until the output goroutine drains it.
		wakeup *outputSignal

		waitingTxsSlots *utils.Slots
		metrics         *perfMetrics
	}

	conflictSetDepConfig struct {
		incomingTxsNode      <-chan *transactionNodeBatch
		outgoingConflictSets chan<- []ExecutionLevels
		completedTxsNode     <-chan TxNodeBatch
		waitingTxsLimit      int
		metrics              *perfMetrics
	}
)

// NewConflictSetManager creates a new conflict set dependency manager.
func NewConflictSetManager(p *ConflictSetParameters) *ConflictSetManager {
	outgoingTxsNodeWithLocalDep := make(chan *transactionNodeBatch, cap(p.IncomingTxs))

	metrics := newPerformanceMetrics(p.PrometheusMetricsProvider, &managerQueues{
		ldgInput: p.IncomingTxs,
		gdgInput: outgoingTxsNodeWithLocalDep,
	})

	return &ConflictSetManager{
		localDepConstructor: newLocalDependencyConstructor(p.IncomingTxs, outgoingTxsNodeWithLocalDep, metrics),
		conflictSetDepManager: newConflictSetDependencyManager(&conflictSetDepConfig{
			incomingTxsNode:      outgoingTxsNodeWithLocalDep,
			outgoingConflictSets: p.OutgoingDepFreeConflictSets,
			completedTxsNode:     p.IncomingCompletedTxs,
			waitingTxsLimit:      p.WaitingTxsLimit,
			metrics:              metrics,
		}),
		parameters: p,
	}
}

// Run starts the local dependency constructors and the conflict set dependency manager.
func (m *ConflictSetManager) Run(ctx context.Context) {
	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		m.localDepConstructor.run(gCtx, m.parameters.NumOfLocalDepConstructors)
		return nil
	})

	g.Go(func() error {
		m.conflictSetDepManager.run(gCtx)
		return nil
	})

	_ = g.Wait()
}

func newConflictSetDependencyManager(c *conflictSetDepConfig) *conflictSetDependencyManager {
	logger.Info("Initializing newConflictSetDependencyManager")
	dm := &conflictSetDependencyManager{
		incomingTxsNode:      c.incomingTxsNode,
		outgoingConflictSets: c.outgoingConflictSets,
		completedTxsNode:     c.completedTxsNode,
		detector:             newDependencyDetector(),
		wakeup:               newOutputSignal(),
		active:               make(map[*conflictSet]time.Time),
		waitingTxsSlots:      utils.NewSlots(int64(c.waitingTxsLimit)),
		metrics:              c.metrics,
	}
	dm.metrics.registerConflictSetMetrics(dm)
	return dm
}

func (dm *conflictSetDependencyManager) run(ctx context.Context) {
	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		dm.constructDependencyGraph(gCtx)
		return nil
	})

	g.Go(func() error {
		dm.processCompletedTransactions(gCtx)
		return nil
	})

	g.Go(func() error {
		dm.outputReadyConflictSets(gCtx)
		return nil
	})

	_ = g.Wait()
}

func (dm *conflictSetDependencyManager) constructDependencyGraph(ctx context.Context) {
	done := context.AfterFunc(ctx, dm.waitingTxsSlots.Broadcast)
	defer done()
	incomingTxsNode := channel.NewReader(ctx, dm.incomingTxsNode)
	for {
		batch, ok := incomingTxsNode.Read()
		if !ok {
			return
		}

		dm.waitingTxsSlots.Acquire(ctx, int64(len(batch.txsNode)))
		if ctx.Err() != nil {
			return
		}
		promutil.AddToGauge(dm.metrics.gdgWaitingTxCount, len(batch.txsNode))

		start := time.Now()
		dm.mu.Lock()
		promutil.Observe(dm.metrics.gdgConstructorWaitForLockSeconds, time.Since(start))
		dm.addBatch(batch)
		dm.mu.Unlock()

		promutil.AddToCounter(dm.metrics.gdgTxProcessedTotal, len(batch.txsNode))
	}
}

// addBatch adds every transaction of the batch to the graph, and only then emits
// the conflict sets of this batch that wait for no in-flight conflict set. Emitting only after
// the whole batch is added ensures that a later transaction in the batch cannot
// connect to an already emitted conflict set of the same batch.
// It must be called with dm.mu held.
func (dm *conflictSetDependencyManager) addBatch(batch *transactionNodeBatch) {
	for _, tx := range batch.txsNode {
		dm.addTx(tx)
	}
	dm.detector.mergeWaitingTx(batch.localDepDetector)

	// Emission freezes the set, preventing duplicate emission for shared members.
	for _, tx := range batch.txsNode {
		f := tx.conflictSet
		if f.pending == 0 && len(f.dependsOnConflictSets) == 0 {
			dm.emit(f)
		}
	}
}

// addTx places tx in a waiting conflict set. Dependencies on waiting transactions become
// dependency edges and merge their conflict sets with tx's conflict set. Dependencies on
// in-flight transactions become conflict set-level dependencies; no transaction edge is stored.
// Local dependencies (within the batch) are already set by the local dependency
// constructor and always point to waiting transactions of this batch.
// It must be called with dm.mu held.
func (dm *conflictSetDependencyManager) addTx(tx *TransactionNode) {
	dm.seq++
	tx.seq = dm.seq

	dependsOnWaitingTxs, dependsOnInFlightConflictSets := dm.splitGlobalDependencies(tx)

	// The local dependency constructor already counted tx if it has local dependencies.
	countedLocally := len(tx.dependsOnTxs) > 0
	isDependent := countedLocally || len(dependsOnWaitingTxs) > 0 || len(dependsOnInFlightConflictSets) > 0
	if isDependent && !countedLocally {
		promutil.AddToGauge(dm.metrics.dependentTxCount, 1)
	}

	// Waiting prerequisites join the same conflict set, so transaction edges stay internal.
	// In-flight conflict sets cannot be merged; their dependencies are recorded below.
	tx.dependsOnTxs = append(tx.dependsOnTxs, dependsOnWaitingTxs...)

	// Join the largest connected conflict set and merge the others into it.
	var target *conflictSet
	for _, dep := range tx.dependsOnTxs {
		if target == nil || len(dep.conflictSet.txs) > len(target.txs) {
			target = dep.conflictSet
		}
	}

	if target == nil {
		target = newConflictSet(tx)
	} else {
		target.txs = append(target.txs, tx)
		tx.conflictSet = target
	}

	// Merge the remaining prerequisite conflict sets into target so all waiting dependencies stay internal.
	for _, dep := range tx.dependsOnTxs {
		if dep.conflictSet != target {
			target.absorb(dep.conflictSet)
		}
	}

	for _, prerequisite := range dependsOnInFlightConflictSets {
		target.addDependency(prerequisite)
	}

	if isDependent {
		target.dependentTxCount++
	}
}

// splitGlobalDependencies returns the transactions from earlier batches that tx depends
// on and that are still waiting, and the in-flight conflict sets that tx depends on.
// It must be called with dm.mu held.
func (dm *conflictSetDependencyManager) splitGlobalDependencies(
	tx *TransactionNode,
) (dependsOnWaitingTxs TxNodeBatch, dependsOnInFlightConflictSets []*conflictSet) {
	for _, dep := range dm.detector.getDependenciesOf(tx) {
		if dep.conflictSet.pending > 0 {
			dependsOnInFlightConflictSets = append(dependsOnInFlightConflictSets, dep.conflictSet)
		} else {
			dependsOnWaitingTxs = append(dependsOnWaitingTxs, dep)
		}
	}

	return dependsOnWaitingTxs, dependsOnInFlightConflictSets
}

// emit freezes the set and queues consumer-owned execution levels.
// It must be called with dm.mu held.
func (dm *conflictSetDependencyManager) emit(f *conflictSet) {
	levels := f.executionLevels()
	f.pending = len(f.txs)
	dm.active[f] = time.Now()

	// An emitted conflict set no longer waits on any dependency in the manager; the consumer
	// owns the sequencing of its internal dependencies.
	promutil.SubFromGauge(dm.metrics.dependentTxCount, f.dependentTxCount)

	// Output slices are separate from membership so consumer changes cannot affect completion.
	promutil.AddToGauge(dm.metrics.gdgDepFreeTxCount, len(f.txs))
	dm.ready = append(dm.ready, levels)
	dm.wakeup.signal()
}

func (dm *conflictSetDependencyManager) processCompletedTransactions(ctx context.Context) {
	completedTxsNode := channel.NewReader(ctx, dm.completedTxsNode)
	for {
		txsNode, ok := completedTxsNode.Read()
		if !ok {
			return
		}

		start := time.Now()
		dm.mu.Lock()
		promutil.Observe(dm.metrics.gdgValidatedTxProcessorWaitForLockSeconds, time.Since(start))
		released, accepted := dm.markCompleted(txsNode)
		dm.mu.Unlock()

		dm.waitingTxsSlots.Release(int64(released))
		promutil.SubFromGauge(dm.metrics.gdgWaitingTxCount, released)
		promutil.AddToCounter(dm.metrics.gdgValidatedTxProcessedTotal, accepted)
	}
}

// markCompleted records completion reports. Once every member of a
// conflict set is reported completed, the set is removed from the graph and every waiting conflict set
// that no longer waits for any in-flight conflict set is emitted. Transactions not in an
// in-flight conflict set (e.g., rejected transactions) and duplicates are ignored.
// It returns the number of transactions in completed conflict sets and the number of accepted reports.
// It must be called with dm.mu held.
func (dm *conflictSetDependencyManager) markCompleted(txsNode TxNodeBatch) (released, accepted int) {
	var unblocked []*conflictSet
	for _, tx := range txsNode {
		f := tx.conflictSet
		if f == nil || f.pending == 0 || tx.completed {
			continue
		}

		accepted++
		tx.completed = true
		f.pending--
		if f.pending > 0 {
			continue
		}

		delete(dm.active, f)
		dm.detector.removeWaitingTx(f.txs)
		released += len(f.txs)

		// Completion unblocks waiting sets only after their last prerequisite finishes.
		for w := range f.dependentConflictSets {
			delete(w.dependsOnConflictSets, f)
			if len(w.dependsOnConflictSets) == 0 {
				unblocked = append(unblocked, w)
			}
		}

		// Detach the completed conflict set so that it does not keep newer conflict sets reachable.
		// Later duplicate feedback for its members is ignored as their conflict set is nil.
		f.dependentConflictSets = nil
		for _, member := range f.txs {
			member.conflictSet = nil
		}
	}

	// Keep waiting feedback invalid for the entire batch, even if an earlier report unblocks its set.
	for _, w := range unblocked {
		dm.emit(w)
	}

	return released, accepted
}

// outputReadyConflictSets writes the emitted conflict sets to the output channel. It is the only
// writer of the output channel, so a slow consumer never blocks construction or
// validation processing.
func (dm *conflictSetDependencyManager) outputReadyConflictSets(ctx context.Context) {
	outgoingConflictSets := channel.NewWriter(ctx, dm.outgoingConflictSets)
	for dm.wakeup.wait(ctx) {
		dm.mu.Lock()
		conflictSets := dm.ready
		dm.ready = nil
		dm.mu.Unlock()

		if len(conflictSets) == 0 {
			continue
		}

		// Ownership transfers on write; do not inspect any output slice afterward.
		txCount := 0
		for _, levels := range conflictSets {
			for _, level := range levels {
				txCount += len(level)
			}
		}

		if !outgoingConflictSets.Write(conflictSets) {
			return
		}

		promutil.SubFromGauge(dm.metrics.gdgDepFreeTxCount, txCount)
	}
}

func (dm *conflictSetDependencyManager) activeConflictSetCount() float64 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return float64(len(dm.active))
}

func (dm *conflictSetDependencyManager) oldestActiveConflictSetAgeSeconds() float64 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	var oldest time.Time
	for _, emitted := range dm.active {
		if oldest.IsZero() || emitted.Before(oldest) {
			oldest = emitted
		}
	}

	if oldest.IsZero() {
		return 0
	}

	return time.Since(oldest).Seconds()
}
