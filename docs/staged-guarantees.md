# Staged Guarantees

> A design pattern for systems where different callers need different consistency levels — and where making that choice explicit, per-call, is more useful than enforcing a single global guarantee.

---

## Definition

**Staged Guarantees** is an architectural pattern in which a unit of work moves through a sequence of discrete pipeline stages, each stage adds a specific, named guarantee, and the caller chooses which stage to wait for. The stages are ordered by strength: each stage's guarantee subsumes all previous ones. The progress of each stage is exposed as a monotonic index — an observable, queryable value that tells any caller exactly how far the pipeline has advanced.

The pattern has four properties that must all be present:

1. **Staged execution** — work moves through discrete, ordered stages. Each stage has a single responsibility and runs independently.
2. **Per-stage indexes** — each stage maintains a monotonic index representing the furthest unit of work it has fully processed. These indexes are first-class — exposed as API, not internal counters.
3. **Per-call wait levels** — the caller chooses which stage to wait for at submission time, not as a global configuration. Different callers, or the same caller at different times, can make different choices.
4. **Consistency metadata on reads** — read results carry the index of the stage they reflect. The caller knows not just the value, but *which point in time* the value is valid for.

---

## The problem it solves

Most systems offer a single consistency level — either they are fast and unsafe, or safe and slow. The choice is made at deployment time and applies to every operation equally.

This is a false constraint. In practice, different operations within the same system have different requirements:

- A payment submission needs to know if it was *accepted* (execution result) — immediately.
- A settlement process needs to know if it is *durable* (survived a crash) — before releasing funds.
- A balance check needs to know if it is *current* (reflects all prior writes) — for a statement, not for every API call.

Forcing all three onto the same guarantee level means either accepting unnecessary latency on the fast path, or accepting unnecessary risk on the slow path.

Staged Guarantees solves this by making the guarantee a parameter of the call, not a property of the system.

---

## Core elements

### 1. The stages

Each stage is a discrete unit of work with a single responsibility. Stages are ordered — a unit of work must pass through stage N before it can enter stage N+1. Each stage runs on its own thread or process, communicating with adjacent stages through a queue. There is no shared mutable state between stages.

The stages define a total order on guarantees. In roda-ledger:

| Stage | Guarantee added |
|---|---|
| Sequencer | Monotonic ID, permanent global order |
| Transactor | Executed, result known, serializable |
| WAL | Durable on disk, crash-safe |
| Snapshotter | Visible to readers, linearizable |

### 2. The indexes

Each stage maintains a monotonic index — the ID of the furthest unit of work the stage has fully processed. The indexes form an invariant chain:

```
snapshot_index ≤ commit_index ≤ compute_index ≤ sequencer_index
```

This chain always holds. It is not an approximation or a hint — it is a hard guarantee enforced by the pipeline. If `commit_index = N`, every unit of work with ID ≤ N has passed through the WAL stage. Every one. No gaps.

The indexes are exposed directly as API. Any caller can query the current value of any index at any time. This is what makes the pattern *observable* — the pipeline's internal progress is not hidden behind an opaque "committed" flag. It is a number you can read, compare, and reason about.

### 3. Per-call wait levels

At submission time, the caller specifies which stage to wait for:

```
submit(operation)                        // fire and forget — wait for nothing
submit_wait(operation, stage=compute)    // wait for execution result
submit_wait(operation, stage=commit)     // wait for durability
submit_wait(operation, stage=snapshot)  // wait for read visibility
```

Waiting means: block until the chosen stage's index has advanced past the submitted operation's ID. This is a simple integer comparison — no locks, no coordination, no callbacks.

Different callers can make different choices in the same system. A bulk import job submits fire-and-forget for maximum throughput. An audit trail writer waits for commit. A balance inquiry waits for snapshot. The system adapts to each caller's requirement without configuration changes.

### 4. Consistency metadata on reads

Read results carry the index of the stage they reflect:

```
get_balance(account_id) → { balance: i64, last_snapshot_tx_id: u64 }
```

The `last_snapshot_tx_id` tells the caller exactly which transactions are reflected in the returned balance. This enables non-blocking freshness checks: instead of waiting for a specific transaction to be visible before reading, the caller reads, checks the returned index, and decides whether the result is fresh enough for their use case.

This is the detail that separates Staged Guarantees from simpler tiered-acknowledgment schemes. The guarantee flows in both directions — writes carry a chosen stage, reads carry a known stage. Callers can reason about consistency without coordination.

---

## Invariants

For the pattern to be valid, three invariants must hold at all times:

**1. Monotonicity** — indexes only advance. A stage's index never decreases. Once a unit of work is processed by a stage, it stays processed.

**2. No gaps** — if stage index = N, all units of work with ID ≤ N have been processed by that stage. There are no holes. This is what makes the index meaningful — it is not "approximately N units processed", it is "every unit up to and including N".

**3. Ordering** — the index chain holds at all times. A stage's index never exceeds the index of the stage before it. Work cannot be durable before it is executed. Work cannot be readable before it is durable.

These invariants are what make per-call wait levels safe. When a caller waits for `commit_index ≥ their_tx_id`, they are not polling an approximation. They are waiting for a precise condition that, once true, is permanently true.

---

## The gaps between indexes

The gaps between indexes are meaningful and observable:

- **`compute_index - commit_index`** — work that has been executed but not yet persisted. This is the durability exposure window. On a crash, this work is lost.
- **`commit_index - snapshot_index`** — work that is durable but not yet visible to readers. Typically nanoseconds in a well-designed pipeline.

These gaps can be monitored as health metrics. A growing `compute - commit` gap under sustained load means the persistence stage is falling behind — a leading indicator of pressure before it becomes backpressure. A system that hides these gaps behind a single "committed" status gives operators no signal until the problem is already critical.

---

## Where it generalizes

Staged Guarantees applies to any system where:

- Work moves through a sequence of stages with increasing durability or visibility
- Different callers have different consistency requirements
- The cost of stronger guarantees is latency, and that cost should be paid only when necessary

Beyond financial ledgers, the pattern applies to:

- **Event sourcing systems** — stages: validated, persisted, projected, cached
- **Distributed databases** — stages: written to leader, replicated to quorum, applied to read replicas
- **Message queues** — stages: received, persisted, delivered, acknowledged
- **Storage engines** — stages: written to buffer pool, flushed to WAL, checkpointed

---

## Relationship to prior art

Several existing systems implement related ideas. Staged Guarantees is not a wholly new invention — it is an identification and formalization of a pattern that exists in fragments across these systems.

**Kafka producer acknowledgments (`acks=0/1/all`)** — tiered acknowledgment levels, but configured globally per producer, not per message. The producer's `acks` setting applies to every message it sends. Staged Guarantees makes this per-call. Kafka also does not expose internal stage indexes as a queryable API, and read results do not carry consistency metadata.

**Raft log replication** — the log has `appended`, `committed`, and `applied` stages with a similar index chain. But Raft exposes these as internal implementation details, not as a caller-facing API. The application layer above Raft typically collapses these into a single "committed" abstraction.

**LMAX Disruptor** — staged pipeline with lock-free queues and sequence numbers, close to the mechanical structure of Staged Guarantees. But Disruptor is a concurrency primitive, not a consistency model. It does not define per-stage guarantees or expose indexes to callers as a consistency API.

**What is different in Staged Guarantees:**
- The indexes are first-class API, not internal counters
- The wait level is a per-call parameter, not a global configuration
- Read results carry the index of the stage they reflect
- The gap between indexes is intentionally observable and useful

---

## Reference implementation

[roda-ledger](https://github.com/tislib/roda-ledger) is the reference implementation of Staged Guarantees for financial transaction processing.

The four pipeline stages (Sequencer → Transactor → WAL → Snapshotter), the three observable indexes (`compute_index`, `commit_index`, `snapshot_index`), the per-call wait levels (`WAIT_LEVEL_COMPUTED`, `WAIT_LEVEL_COMMITTED`, `WAIT_LEVEL_SNAPSHOT`), and the consistency metadata on balance reads (`last_snapshot_tx_id`) are all direct expressions of this pattern.

The `GetPipelineIndex` gRPC endpoint exposes all three indexes directly. The gap between them is the primary operational health signal.