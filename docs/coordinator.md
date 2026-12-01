<!--
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
-->
# Coordinator Service

1.  [Overview](#1-overview)
2.  [Core Responsibilities](#2-core-responsibilities)
3.  [Configuration](#3-configuration)
4.  [Workflow Details](#4-workflow-details)
    * [Step 1. Block Ingestion](#step-1-block-ingestion)
    * [Step 2. Dependency Analysis & Parallel Validation](#step-2-dependency-analysis--parallel-validation)
    * [Step 3. Signature Verification](#step-3-signature-verification)
    * [Step 4. Final Validation and Commit](#step-4-final-validation-and-commit)
    * [Step 5. Status Aggregation and Feedback Loop](#step-5-status-aggregation-and-feedback-loop)
    * [Step 6. Post-Commit Processing](#step-6-post-commit-processing)
5.  [Dependency Graph Management](#5-dependency-graph-management)
    * [A. Dependency Types](#a-dependency-types)
    * [B. Identifying Dependency-Free Transactions](#b-identifying-dependency-free-transactions)
    * [C. Conflict-Set Manager for External Consumers](#c-conflict-set-manager-for-external-consumers)
6.  [gRPC Service API](#6-grpc-service-api)
7.  [Failure and Recovery](#7-failure-and-recovery)

## 1. Overview

The Coordinator service acts as the central orchestrator of the transaction validation and commit pipeline. It sits between the
Sidecar and a collection of specialized verification, validation and commit services. Its primary role is to manage the complex 
flow of transactions, from initial receipt to final status reporting, by leveraging a transaction dependency graph to maximize 
parallel processing while ensuring deterministic outcomes.

## 2. Core Responsibilities

The [Coordinator](/service/coordinator) service performs five main tasks:

1.  **Receive Blocks:** Ingests blocks of transactions from the Sidecar service.
2.  **Manage Dependencies:** Utilizes a `Dependency Graph Manager` to construct and maintain a directed acyclic graph (DAG) of transaction dependencies. 
This is the core mechanism for identifying which transactions can be safely processed in parallel.
3.  **Dispatch for Signature Verification:** Forwards dependency-free transactions to a `Signature Verifier Manager`, which distributes the workload
among available `Signature Verifier` services for structural validation and signature checks.
4.  **Dispatch for Final Commit:** Routes transactions that have passed signature verification to a `Validator-Committer Manager`, which in turn distributes
them to available `Validator-Committer` services for final MVCC checks and commitment to the database.
5.  **Aggregate and Relay Statuses:** Receives final transaction statuses from the `Validator-Committer Manager`, notifies the `Dependency Graph Manager` 
to update the graph, and relays the status for each transaction back to the Sidecar.

## 3. Configuration

The Coordinator service requires the following configuration settings, provided in a standard YAML [configuration file](/cmd/config/samples/coordinator.yaml):

 - *Signature Verifier Endpoints:* Address(es) of the signature verifier service node(s).
 - *Validator-Committer Endpoints:* Address(es) of the validator-committer service node(s).
 - *Listen Address:* The local address and port where the Coordinator will host its gRPC service.

## 4. Workflow Details

The Coordinator manages a multi-stage, pipelined workflow to process transactions efficiently. This pipeline relies on a series of Go channels
for communication between its internal components.

**Inter-component Communication Channels**

```go
// sender: coordinator sends received transactions to this channel.
// receiver: dependency graph manager receives transactions batch from this channel and construct dependency
//           graph.
coordinatorToDepGraphTxs chan *dependencygraph.TransactionBatch

// sender: dependency graph manager sends dependency free transactions nodes to this channel.
// receiver: signature verifier manager receives dependency free transactions nodes from this channel.
depGraphToSigVerifierFreeTxs chan dependencygraph.TxNodeBatch

// sender: signature verifier manager sends valid transactions to this channel.
// receiver: validator-committer manager receives valid transactions from this channel.
sigVerifierToVCServiceValidatedTxs chan dependencygraph.TxNodeBatch

// sender: validator committer manager sends validated transactions nodes to this channel. For each validator
//         committer server, there is a goroutine that sends validated transactions nodes to this channel.
// receiver: dependency graph manager receives validated transactions nodes from this channel and update
//           the dependency graph.
vcServiceToDepGraphValidatedTxs chan dependencygraph.TxNodeBatch

// sender: validator committer manager sends transaction status to this channel. For each validator committer
//         server, there is a goroutine that sends transaction status to this channel.
// receiver: coordinator receives transaction status from this channel and forwards them to the sidecar.
vcServiceToCoordinatorTxStatus chan *protoblocktx.TransactionsStatus
```

### Step 1. Block Ingestion

The process begins when the Coordinator receives a block from the Sidecar. The Sidecar has already performed an initial pass to mark any 
transactions with duplicate identifiers within its active, in-flight transaction list. The Coordinator then places these transactions 
onto the `coordinatorToDepGraphTxs` channel.

### Step 2. Dependency Analysis & Parallel Validation

The [`Dependency Graph Manager`](/service/coordinator/dependencygraph)
consumes transactions from the `coordinatorToDepGraphTxs` channel and builds a dependency graph. This process
identifies all transactions that are "dependency-free" and can be immediately scheduled for validation. These dependency-free transaction
nodes are sent to the `depGraphToSigVerifierFreeTxs` channel.

### Step 3. Signature Verification

The [`Signature Verifier Manager`](/service/coordinator/signature_verifier_manager.go) receives dependency-free nodes from the `depGraphToSigVerifierFreeTxs` channel and acts as a load balancer,
distributing the transactions across a pool of available `Signature Verifiers`. The manager also keeps track of all requests sent to each 
verifier service. If a service fails, the manager forwards any pending requests to another available service to ensure no transactions are lost.
These services perform preliminary checks, including signature
verification and structural validation. If a transaction fails these checks, the `Signature Verifier` returns an invalid status. The `Signature Verifier Manager`
then sets this invalid status directly on the transaction node. It is important to note that all transactions, both valid and those marked as invalid, 
are passed along to the next stage via the `sigVerifierToVCServiceValidatedTxs` channel. This ensures that even invalid transactions reach the 
`Validator-Committer` service, which will see the pre-set invalid status, skip its own validation, and simply record the final invalid status in the database.

### Step 4. Final Validation and Commit

The [`Validator-Committer Manager`](/service/coordinator/validator_committer_manager.go) receives verified transactions from the `sigVerifierToVCServiceValidatedTxs` channel and routes them to
available `Validator-Committer` services. The manager also keeps track of all requests sent to each verifier service. If a service fails, the manager
forwards any pending requests to another available service to ensure no transactions are lost.  The `Validator-Committer` services execute their own
three-phase pipelined process (Prepare, Validate, Commit) to perform final MVCC checks against the database and commit the results.

### Step 5. Status Aggregation and Feedback Loop

As transactions are committed or aborted by the `Validator-Committer` services, their final statuses are sent back to the `Validator-Committer Manager`.
This manager then forwards the results to two separate channels:
1.  The final node status (committed or aborted) is sent to the `vcServiceToDepGraphValidatedTxs` channel. The `Dependency Graph Manager` consumes
this to update the graph, which may resolve dependencies for other waiting transactions.
2.  The raw transaction status is sent to the `vcServiceToCoordinatorTxStatus` channel. The Coordinator consumes this and forwards the statuses
to the Sidecar for final aggregation and delivery to clients.

A held or halted `_checkpoint` transaction has `CheckpointFeedback` instead of a transaction status. Saving a status
for a held checkpoint would cause its retry to be rejected as a duplicate. See [validator-committer.md](validator-committer.md),
Task 2 step **e**.

The coordinator handles this feedback in three steps:

1. Forward the batch to the sidecar, even if it has no statuses. Drop it only if it has neither statuses nor feedback.
2. Use the feedback's `TxRef` to remove the checkpoint from `txBeingValidated` and release its dependency-graph node.
   Otherwise, a retry would wait forever on the old node's writes.
3. Count the feedback as one transaction when updating `numTxsInProgress` and the status queue's count. The `txCount`
   helper handles both statuses and feedback. Without this count, the coordinator would never report idle after a hold,
   and the sidecar could not restart its session.

The coordinator forwards feedback unchanged. The sidecar decides whether to wait or stop.
See [Checkpoint feedback gate](sidecar.md#checkpoint-feedback-gate).

### Step 6. Post-Commit Processing
If a committed transaction creates or updates a namespace, a post-commit process is triggered to update the system's policies. The `Validator-Committer Manager`,
in conjunction with a [`Policy Manager`](/service/coordinator/policy_manager.go), ensures that all `Signature Verifier` services are updated with the new endorsement policy for that namespace. 
This update is not performed immediately via a separate call. Instead, for efficiency, the policy update is "piggybacked" onto the next validation
request sent to each verifier. The verifier then updates its internal policy list before processing the accompanying transactions.

## 5. Dependency Graph Management

The core component enabling parallel processing is the transaction dependency graph, managed by the `Dependency Graph Manager` on behalf of the Coordinator.
This directed acyclic graph (DAG) ensures deterministic outcomes despite concurrent execution.

### A. Dependency Types

An edge from a later transaction ($T_j$) to an earlier transaction ($T_i$) indicates that $T_i$ must be finalized before $T_j$ can be validated. The graph tracks three types of dependencies:

1.  **Read-Write Dependency ($T_{i}\xleftarrow{rw(k)}T_{j}$):** $T_i$ writes to key `k`, and a later transaction $T_j$ reads the *previous* version of `k`.
If $T_i$ is valid, $T_j$ must be invalid because it read a stale value.
2.  **Write-Read Dependency ($T_{i}\xleftarrow{wr(k)}T_{j}$):** $T_i$ reads key `k`, and a later transaction $T_j$ writes to `k`. This dependency is used
to enforce commit order. $T_j$ cannot be committed before $T_i$ is finalized, otherwise $T_i$'s read would become stale, violating the original block order.
3.  **Write-Write Dependency ($T_{i}\xleftarrow{ww(k)}T_{j}$):** Both $T_i$ and $T_j$ write to the same key `k`. This dependency ensures $T_j$ is not 
committed before $T_i$, preventing $T_j$'s write from being overwritten and lost.

### B. Identifying Dependency-Free Transactions

Transactions that have no outgoing edges in the graph (an out-degree of zero) have no outstanding dependencies. These are the transactions that the Coordinator
identifies and sends out for parallel validation and commit.

### C. Conflict-Set Manager for External Consumers

The dependencygraph package exports `ConflictSetManager` and `ConflictSetParameters`.
External consumers can use them to schedule transaction execution.
The coordinator does not use this manager.
For example, an EVM consumer can use the output to decide which transactions may run together.
The consumer runs the transactions. The manager does not execute them.

#### How to number input batches

Send input batches through `IncomingTxs`.
For each new manager, batch IDs must start at 1 and increase by 1.
Do not skip or repeat an ID.

For example, send batches numbered 1, 2, then 3.
If you send 1, then 3, batch 3 waits for batch 2.
If batch 2 never arrives, batch 3 and all later batches remain blocked.
Starting with ID 0 also blocks processing. The manager does not report an error for these IDs.
Block and transaction numbers are separate from batch IDs. They do not control batch delivery.

#### What counts as a conflict

Two transactions conflict when both use the same key and at least one writes it.
The manager keeps the earlier transaction ahead of the later one.
Two transactions that only read a key do not conflict.

Examples:

| Earlier transaction | Later transaction | Conflict? |
|---|---|---|
| T1 writes `k1` | T2 reads `k1` | Yes. T2 waits for T1. |
| T1 reads `k1` | T2 writes `k1` | Yes. T2 waits for T1. |
| T1 writes `k1` | T2 writes `k1` | Yes. T2 waits for T1. |
| T1 reads `k1` | T2 reads `k1` | No. They may run together. |
| T1 writes `k1` | T2 writes `k2` | No. They may run together. |

The manager also adds a read of `(_meta, nsId)` for each non-system namespace a transaction uses.
This read links normal transactions to changes in their namespace's policy.
The consumer does not need to list this read itself.

For example, one input batch contains:

- T1 writes `k1` in namespace `ns1`.
- T2 writes `k2` in namespace `ns1`.
- T3 changes that namespace's policy by writing key `ns1` in namespace `_meta`.

T1 and T2 both get an automatic read of `(_meta, ns1)`.
These reads do not conflict with each other, so T1 and T2 may run together.
T3's write conflicts with both reads, even though T1 and T2 use different user keys.
Their execution levels are [T1, T2], then [T3].

#### How transactions form a set

A conflict set contains transactions linked by conflicts.
They do not all need to use the same key.
A transaction can link two others that do not conflict with each other.

Suppose one input batch contains these transactions in this order:

| Transaction | Writes |
|---|---|
| T1 | `k1` |
| T2 | `k1` and `k2` |
| T3 | `k2` |

T2 conflicts with both T1 and T3. This puts all three in one set.
T1 and T3 do not share a key.
They still run in three levels: [T1], then [T2], then [T3].
T3 must wait for T2, and T2 must wait for T1.

Each transaction belongs to exactly one set.
Sets are formed before any output from that input batch is sent.
Transactions that do not connect to this set form separate sets.
For example, a T4 that writes only `k3` forms its own set.
That set may run at the same time as the T1/T2/T3 set.

#### How execution levels work

`ExecutionLevels` holds the levels of one conflict set:

```go
// ExecutionLevels holds the execution levels of one conflict set.
type ExecutionLevels []TxNodeBatch
```

Transactions within one level may run in parallel.
Finish every transaction in a level before starting the next level.
A transaction goes after the latest level of the earlier transactions it depends on.
The consumer must enforce these rules. The manager sends all levels together.

Suppose one input batch contains:

| Transaction | Reads | Writes |
|---|---|---|
| T1 | — | `k1` |
| T2 | — | `k2` |
| T3 | `k1` and `k2` | — |
| T4 | — | `k3` |

T3 depends on both T1 and T2. T4 does not conflict with any of them.
The output contains two sets:

```text
Set A:
  Level 1: [T1, T2]
  Level 2: [T3]

Set B:
  Level 1: [T4]
```

Run T1 and T2 together. Start T3 only after both finish.
T4 may run at any time alongside set A.
A slow T2 delays T3 even if T1 has already finished.

`OutgoingDepFreeConflictSets` sends `[]ExecutionLevels`.
One channel message can contain several ready sets.
The outer list holds sets. Each set holds levels. Each level holds transaction nodes.
For the output above, `output[0][0]` contains T1 and T2.
`output[0][1]` contains T3. `output[1][0]` contains T4.

Within a level, listed order follows batch IDs, then transaction positions within each batch.
Block and transaction numbers do not affect that order.
The listed order is stable, but parallel transactions may finish in either order.
For example, if T1 appears before T2 in level 1, T2 may still finish first.

#### Why new transactions wait for a whole in-flight set

A set becomes in flight when it is ready for output, even before the consumer receives it.
Its members and levels no longer change.
It stays in flight until the consumer reports every member as completed.

A new transaction joins a waiting set if it conflicts with a member of that set.
If it connects two waiting sets, the manager merges them.
But a new transaction cannot join or merge with an in-flight set.
It must wait for that entire in-flight set to complete.

Use set A from the level example above: [T1, T2], then [T3].
After A has been sent, a new T5 arrives and reads `k1`.
T5 conflicts only with T1. T3 also reads `k1`, so T3 and T5 do not conflict.
T5 stays outside A and waits for A to complete.
Reporting T1 does not release T5. T2 and T3 must also be reported.
The manager releases dependencies between sets only after full-set completion.

A waiting set may depend on more than one in-flight set.
For example, a new T6 writes `k1` and `k3`.
It waits for both set A and set B above to complete.
Completing A alone does not release T6.

#### How waiting sets grow and merge

A set waiting for in-flight sets can gain new transactions across input batches.
Two waiting sets can merge when a new transaction connects them.
Completion timing can therefore change which transactions form a set.

For example, an in-flight set A writes `k1`.
While A is still being processed:

1. Batch 2 brings T7, which writes `k1` and `k2`. T7 waits for A.
2. Batch 3 brings T8, which writes `k2`. T8 joins T7's waiting set.
3. When A completes, the manager sends [T7], then [T8] as levels of one set.

If A completes before batch 3 is added, T7 may already be in flight.
T8 then forms another set and waits for T7's whole set instead.
The dependency order stays the same, but set boundaries differ.

For a merge example, suppose set A writes `k1` and set B writes `k2`.
Both are in flight. T9 writes `k1` and `k3`. T10 writes `k2` and `k4`.
T9 and T10 form separate waiting sets.
A later T11 writes `k3` and `k4`, connecting both waiting sets.
The merged set waits for both A and B.
Its levels are [T9, T10], then [T11].

#### Which keys the consumer must supply

The manager only knows the read and write keys listed in each input transaction.
List every key needed to detect conflicts before submitting the transaction.

For example, T1 writes `k1`. T2 reads `k1` but does not list that read.
The manager may put them in separate sets and let them run concurrently.
Levels inside a set cannot fix this missing information.
The same problem occurs if an EVM call discovers a read from another contract during execution.
The level schedule alone does not make those undeclared accesses safe.

#### Who owns the output lists

The consumer owns all three list levels:

- The outer list of conflict sets.
- Each set's list of execution levels.
- Each level's list of transaction nodes.

It may modify or reuse these lists. Transaction nodes remain shared with the manager.
Keep the original `*TransactionNode` pointers for completion reports. Do not replace them with copies.

For example, save T1's pointer from `output[0][0][0]` before clearing an output list.
You may clear that list after using its schedule.
Report the saved pointer when T1 is completed. A newly created copy is not the same node.
Changing an output list does not change the members the manager waits for.

#### How to report completion

Send completed transactions through `IncomingCompletedTxs`.
Report every member of a received set exactly once.
Report both successful and failed transactions. The manager does not check their outcomes.
Report only after processing is finished and the outcome is final.
Any changes needed by later transactions must be visible before reporting completion.

For example, if T1 updates `k1`, make that update visible before reporting T1.
If T2 fails, finish any rollback before reporting T2.
A transaction that will be retried is not yet completed.

A report may contain part of one level, several levels, or transactions from several sets.
Report order does not matter. Execution must still follow the level schedule.

For example, process set A = [[T1, T2], [T3]] and set B = [[T4]].
You may report [T2, T4] first, then [T3], then [T1].
T3 must have executed after T1 and T2 finished, even though T1's report arrives last.
Set A completes only after that last report. Set B completes after the first report.

Duplicate reports are ignored.
So are reports for rejected nodes that never entered a set, or for sets still waiting for dependencies.
For example, reporting T5 while its set is waiting for A does not count as completion.
Report it after receiving and processing its set.
Sending T1's pointer twice counts only once.

Missing a report keeps that set's slots occupied and blocks sets that depend on it.
For example, losing T2's report leaves set A in flight even if all its execution has finished.
No timeout or automatic recovery is provided.

#### Capacity and slow consumers

`WaitingTxsLimit` limits transactions accepted into the manager's graph.
It includes transactions waiting for in-flight sets, waiting for output, or being processed.
Transactions stay counted until their whole set completes.
A whole batch is accepted as soon as at least one slot is free.
With a positive limit L and a maximum batch size B, at most L + B - 1 transactions stay counted.

For example, a limit of 50 and batches of at most 5 allow up to 54 counted transactions.
If 49 slots are occupied, the next batch of 5 is accepted, raising the count to 54.
Further batches wait until enough whole sets complete to leave at least one free slot.
For example, completing a 1-member set lowers the count from 54 to 53. Input still waits.
At least 5 transactions must be removed through whole-set completion to lower the count to 49.
The next batch can then be accepted.
Input queues, local processing, and a batch waiting for a slot can hold extra transactions.
This limit is not a bound on total memory use.

There is no separate limit on one set's size.
A small input batch does not keep a set small: waiting sets can grow across batches.
For example, while a set using `k1` is being processed, new writes to `k1` collect in a waiting set.
That waiting set may use all available slots.
Later transactions using unrelated keys then also wait for a free slot.

Finishing one execution level does not release slots early.
For example, set A has 3 transactions across 2 levels.
Reporting both transactions in level 1 still leaves all 3 slots occupied.
Reporting the last transaction in level 2 releases all 3 slots.
Splitting execution into smaller chunks does not change this rule.

#### Metrics

`ConflictSetManager` updates the shared transaction counts.

`coordinator_dependency_graph_dependent_transactions` counts transactions waiting on dependencies.
This includes a transaction that waits only for an in-flight set.
When its set becomes ready for output, its contribution is removed from this count.
For example, T5 waits for in-flight set A. This adds 1 to the gauge.
Once A completes and T5's set becomes ready, that 1 is removed.
Dependencies within T5's set are then handled through its execution levels, not this gauge.

The validated-transaction counter counts accepted completion reports, not successful outcomes.
The graph-size gauge drops only when a whole set completes.
For example, reporting 2 members of a 3-member set raises the counter by 2.
The graph-size gauge still counts all 3 until the final report.

`coordinator_global_dependency_graph_dependency_free_size` counts transactions ready for output.
It rises when a set becomes ready and drops after a successful send to the output channel.
For example, a ready 3-member set adds 3, regardless of its number of levels.
A blocked output writer keeps those 3 counted. A successful send removes them from this count.
It does not remove them from the graph-size count.

The manager also records time spent waiting for the graph lock during input and completion processing.
Seven other timing histograms are used only by `Manager`.
For example, those seven stay empty when using only `ConflictSetManager`.
This does not mean processing takes no time.

`coordinator_global_dependency_graph_active_conflict_sets` counts sets ready or sent but not yet fully reported.
`coordinator_global_dependency_graph_oldest_active_conflict_set_age_seconds` shows the oldest such set's age.
For example, set A becomes ready at 12:00 and its output is not read until 12:01.
Its age already includes that minute of waiting.
Partial completion reports do not reset its age.
Once every member is reported, A is removed from these metrics.
If no active sets remain, both metrics report zero.

Growing age can indicate slow output reads, slow processing, or missing completion reports.
These metrics help diagnose delays. They do not trigger recovery.
See the [metrics reference](metrics_reference.md) for their full definitions.

## 6. gRPC Service API

The Coordinator exposes a gRPC API (`CoordinatorClient`) that is primarily used by the Sidecar for sending blocks and managing state.

```go
BlockProcessing(ctx context.Context, opts ...grpc.CallOption) (Coordinator_BlockProcessingClient, error)
```
  * This API starts bidirectional streaming RPC. The Sidecar streams blocks to the Coordinator, which in turn streams back the final status of each transaction within those blocks.

```go
SetLastCommittedBlockNumber(ctx context.Context, in *protoblocktx.BlockInfo, opts ...grpc.CallOption) (*Empty, error)
``` 
  * This API allows the Sidecar to inform the Coordinator about the latest block number that has been successfully and sequentially committed.
  The Coordinator then passes this to the Validator-Committer service to store in the state database. This is used for state synchronization during recovery.

```go
GetLastCommittedBlockNumber(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*protoblocktx.LastCommittedBlock, error)
```
  * This API retrieves the last committed block number by querying the Validator-Committer service, which reads the data from the state database.

```go
GetNextExpectedBlockNumber(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*protoblocktx.BlockInfo, error)
```
  * This API is used by the Sidecar on startup/recovery to ask the Coordinator which block it should fetch next from the ordering service.

```go
GetTransactionsStatus(ctx context.Context, in *protoblocktx.QueryStatus, opts ...grpc.CallOption) (*protoblocktx.TransactionsStatus, error)
```
  *  This API queries the final status of specific transactions by their IDs. The Coordinator forwards this query to a Validator-Committer service, which reads the status from the database.

```go
GetConfigTransaction(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*protoblocktx.ConfigTransaction, error)
```
  * This API retrieves the latest system configuration transaction by querying a Validator-Committer service, which reads it from the database.

```go
NoPendingTransactionProcessing(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*wrapperspb.BoolValue, error)
```
  * This API returns true when all previously submitted transactions have been processed. It is polled by the Sidecar during recovery, while no block-processing stream is active. Because the Validator-Committer keeps producing statuses into the coordinator's bounded status queue even when no stream is draining it, each call drains and discards any queued statuses. This frees the blocked Validator-Committer writers so processing can complete; discarding is safe because the statuses are already durable in the state database and the Sidecar recovers them from there. Without this drain, a backlog larger than the queue capacity would deadlock the recovery handshake.

## 7. Failure and Recovery

The system is designed to be resilient to Coordinator failures.

* **State Persistence:** The Sidecar periodically stores the block number of the last sequentially completed block in the state database.
* **Restart Procedure:** When the Coordinator restarts after a failure, it reads this last committed block number from the database.
* **Resuming Operation:** It instructs the Sidecar to begin fetching blocks starting from the next expected block number.
* **Idempotent Commits:** It is possible that transactions within these newly fetched blocks have already been committed by `Validator-Committer`
services before the failure. This is handled gracefully because the `Validator-Committer` services are designed to be idempotent. 
When a transaction is resubmitted, the service checks if a status for that txID, block number, and transaction index already exists. 
If so, it returns the existing status without re-committing the transaction, ensuring data consistency.


## Combined live transaction results

Verifier and VC feedback use `servicepb.TxStatusBatch.tx_result`. Each `TxResult` contains the unchanged shared `TxStatus` plus optional blind-write versions. Verifier results and status-only lookup adapters have no version payload. VC returns versions for committed live results.

Managers track transactions by block number and transaction position. Dropping an untracked/duplicate response removes its entire result, including versions. Accounting counts result entries plus checkpoint feedback, never version keys.

Results are queued before dependency nodes are released. Pending Coordinator resubmissions retain this ordering. When VC finds an already-committed transaction at the same height, it returns the stored status without blind-write versions: historical assigned versions are not persisted, and current state may reflect later writes.
