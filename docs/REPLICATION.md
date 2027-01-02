# Replication and distributed coordination — consistency contract (Issue #28)

Status: **implemented (see \u00a77). Single-node default unchanged; cluster mode opt-in.** This document replaces the
earlier preliminary sketch. It records (1) what the current code actually
does at every durable boundary, (2) the contract a replication design
must satisfy, (3) the evaluated options, and (4) the prerequisite work
that must land — each with tests — before any HA claim could be made.

## 1. Investigation: current durable transitions

Traced from the code (all paths on `main` after #17/#19):

| # | Transition | Durable record | Ack rule today |
| - | ---------- | -------------- | -------------- |
| 1 | Producer sends record | ingress channel (volatile) | — |
| 2 | Global sequence assigned | reorder buffer admission (volatile reservation) | — |
| 3 | Lane appends record to segment | segment file `write_all` (unsynced) | — |
| 4 | Lane syncs segment + sequence checkpoint | `sync_active`: checkpoint entry synced, then segment synced | — |
| 5 | Coordinator retires in sequence order | commit journal entry appended **and synced** (`append_batch_timed`) | watermark/visibility advance in memory only after sync |
| 6 | Producer ACK | oneshot reply | only after step 5 |
| 7 | Dedup mapping | inside the same journal entry (v2), synced at step 5 | duplicate retry after crash resolves to original sequence |
| 8 | Consumer session join/fence | consumer-journal `KIND_JOIN` synced | join ack after sync |
| 9 | Delivery exposed | `KIND_DELIVER` (attempt + delivery id) synced **before** fetch response | attempt cannot be reset by restart |
| 10 | Consumer ACK | `KIND_ACK` synced before ACK response | committed offset journaled first |
| 11 | Consumer NACK / expiry | `KIND_NACK` synced before response | retry never exposes next attempt early |
| 12 | Dead-letter | DLQ entry synced, then consumer-journal `KIND_DEAD` synced | original resolves only after both |
| 13 | Group membership change | `KIND_GROUP_JOIN/LEAVE` synced, then per-partition `KIND_JOIN` fences synced | epoch/ownership durable before responses |
| 14 | Retention deletion | manifest intent synced → unlink → dir sync → completion synced | retained start never advances early |

Key structural facts that constrain any replication design:

- **The commit journal entry carries no payload** (`sequence, partition,
  offset, visible_end, producer`). Record bytes exist only in the
  leader's segment files at ack time. Replicating the journal alone
  cannot rebuild follower segments; a payload-carrying replication log
  (or segment transfer) is required. This is the single largest gap.
- **Segments are written before the journal commit** (lane append →
  completion → journal). A follower cannot simply replay "the journal";
  it must receive record payloads in an order that lets it append to its
  own segments and then apply the same journal entries.
- **There are several independent durable streams**: commit journal,
  per-partition sequence checkpoints, consumer-state journal, DLQ
  journal, retention manifests, partition-count metadata. Failover must
  not lose or reorder across streams in ways that break invariants
  (e.g. DLQ resolved but DLQ entry lost; committed offset ahead of the
  records it references).
- **One dispatcher process is the sole sequencer.** Global order,
  dedup, and per-partition offsets all derive from that single writer.
  Replication therefore replicates a *single-writer log*, which is
  exactly the shape Raft leaders produce — no multi-writer conflict
  resolution is needed for the producer path.

## 2. Consistency contract

Answers to the eleven contract questions. "Committed" below means
*replication-committed* under the future protocol, not merely locally
synced.

1. **Committed entry**: a replication-log entry containing (global
   sequence, partition, offset, visible_end, producer identity, record
   key/value) that is durably persisted on a majority of voters
   (including the leader) — and, once a leader exists, whose term/index
   chain is contiguous from the previous committed entry.
2. **Producer ACK**: emitted only after the entry is replication-
   committed **and** applied locally in sequence order (segment append +
   journal sync on the leader, as today). Never on leader-local sync
   alone (unless explicitly configured as RPO>0 async, which must be a
   separate, loudly-labelled mode — default off).
3. **Replica count**: majority of configured voters must persist before
   ack (3 voters → 2; 5 → 3). Followers persist before replying.
4. **Quorum unavailable**: no acks. The leader fail-stops admission
   (health → Unhealthy, error acks), exactly like today’s storage
   failure path. Reads of already-committed data may continue only if
   explicitly designed as stale reads; default fail-closed.
5. **Election**: candidate increments term, persists vote-state
   (`current_term`, `voted_for`) before requesting votes, votes for
   itself, and needs a majority of grants from voters whose logs are
   not more up-to-date (`src/replication.rs`: term-then-index
   comparison). Randomized timeouts desynchronise candidates.
   *Current-term commitment wording (corrected)*: only entries from
   the leader's **current term** count toward the majority-commit
   rule in the classic Raft proof (commit-by-counting-replicas);
   older-term entries become committed only indirectly, when a
   current-term entry that follows them is committed. The original
   CodeRabbit wording implied any majority-replicated entry in any
   term is committed. OpenRaft implements the correct rule; the
   oracle (`src/replication.rs`) is consistent with it.
6. **Stale leaders**: a leader that discovers a higher term (RPC reply,
   heartbeat failure with higher term) steps down immediately, stops
   acking, and marks the pipeline Unhealthy. Followers reject appends
   with term < current_term. Two leaders can briefly coexist during a
   partition, but only the majority-side one can commit/ack; the
   minority leader’s entries are uncommitted and will be truncated.
7. **Follower recovery/catch-up**: on restart the follower reloads its
   vote-state, truncates any uncommitted divergent tail (entries beyond
   the leader’s prev-log check), then accepts AppendEntries from the
   leader’s nextIndex, repairing gaps via conflict hints
   (`check_append`/`reconcile_append` semantics in `src/replication.rs`).
   *Matches the implementation*: `reconcile_append` keeps the prefix
   through `prev_index`, keeps existing entries whose terms match the
   incoming batch (including empty heartbeats and delayed, fully
   matching appends — a valid suffix beyond the batch is preserved),
   and truncates only at the **first** conflicting term, then appends
   the remainder. Regression: `reconcile_preserves_matching_suffix_on_empty_and_prefix_appends`.
8. **Producer dedup across failover**: dedup mappings live inside commit
   journal entries, which are replication-committed before ack. A new
   leader’s journal therefore contains every acked mapping; recovery
   rebuilds dedup from the journal exactly as today. Unacked entries a
   dead leader created may be truncated — producers retry with the same
   `(producer_id, producer_seq)` and re-accept cleanly.
9. **Consumer ACKs / DLQ across failover**: consumer-journal and DLQ
   transitions must be part of the replicated state, sequenced by the
   leader (single-writer again makes this tractable: consumer ops are
   already serialized by the coordinator). A consumer ACK may be
   reported only after its journal entry is replication-committed; a
   DLQ resolution only after both the DLQ entry and the resolution are
   committed. Failover may therefore redeliver (at-least-once) but
   cannot lose a DLQ-resolved record or resurrect an acked one beyond
   the existing duplicate semantics.
10. **Membership/ownership serialization**: group membership changes go
    through the leader’s replicated log so all brokers (and any future
    consumer-facing nodes) see one epoch order. Per-partition ownership
    fences (generation increments) are committed entries. A stale owner
    on an old leader cannot commit ownership changes on the majority
    side; its local generation bumps are uncommitted and discarded.
11. **Ordering across migration**: per-key ordering is preserved iff
    routing (partition-count/epoch) is itself replicated state applied
    atomically with the entries it governs. Partition expansion must
    therefore be a log entry that takes effect at a specific global
    sequence boundary: entries before it route by the old epoch, entries
    after by the new one. No entry may be routed by two epochs.
    *Current status*: partition count is fixed at startup and not
    migrated (see §7 limitations). Cross-partition routing migration
    would additionally need a **drain/barrier guarantee**: stop
    admitting under the old epoch, wait until all in-flight entries
    under it are committed *and applied* on a majority, then switch
    epoch atomically in the log. Until that barrier exists, routing
    changes are a restart-time, all-nodes-simultaneous configuration
    change, not a rolling one.

## 0. Library evaluation and selection (Phase 0, Issue #28 follow-up)

Evaluated against the current stable releases inspectable from
crates.io at the time of writing (versions/licenses below are from
`cargo info`, trait surfaces from the published crate sources):

| Criterion | OpenRaft 0.10.2 (databendlabs) | raft-rs 0.7.0 (tikv) |
| --------- | ------------------------------ | -------------------- |
| Model | Managed async node (`Raft::new`, `client_write`, `initialize`, leadership APIs); core tasks owned by the library | Stateless engine (`RawNode`): caller drives tick/step/message routing and persistence themselves |
| Runtime fit | Tokio-native (`openraft-rt-tokio`), matches our runtime | Runtime-agnostic; glue (timers, IO loops) is ours |
| Storage contract | Explicit traits: `RaftLogStorage` (append with flush callback, vote/comitted persistence, truncate, purge), `RaftLogReader`, `RaftStateMachine` (streaming apply with responders), snapshot builder/install | Engine emits `Storage` intentions via `Ready`; caller persists log+hardstate atomically — more freedom, more ways to get atomicity wrong |
| Snapshots | First-class snapshot builder/install + `SnapshotPolicy`; snapshot data type is application-owned (fits segment-file bundles) | Caller-designed snapshot/state-machine sync (raft-proto snapshots) |
| Membership | Built-in majority `Membership`/`ChangeMembers`, joint-consensus edits via API | Engine-level conf changes; membership logic largely caller-owned |
| Transport | `RaftNetworkFactory` + v2 streaming RPC traits (`NetAppend`, `NetVote`, snapshot transfer) we must implement (e.g. over TCP) | Transport entirely caller-owned (protobuf codec by default) |
| Testing | `testing` module/runtime suites in-crate | Extensive engine tests upstream; integration harness is caller's |
| License / MSRV | MIT OR Apache-2.0; rust-version 1.88 (our toolchain is newer) | Apache-2.0; rust-version unspecified in metadata |
| Maintenance signal | Active 0.10 line from Databend; current stable 0.10.2 | Long-lived TikV project; 0.7 line moves more slowly (engine stability over feature churn) |

**Selection: OpenRaft.** Deciding factors for this codebase: (1) the
managed node API owns election timers, replication tasks, and commit
pipelining — exactly the parts a home-grown or engine-driven
integration is most likely to get subtly wrong; (2) its storage traits
map directly onto our durable files (append+flush-callback over a
framed payload log, vote persistence over our atomic metadata pattern,
truncate/purge over segment-aware truncation); (3) `client_write`
returns after commit+apply, which is precisely our ack gate; (4) our
single-sequencer dispatcher maps onto one leader-appended log with no
multi-writer reconciliation. Costs accepted: a large trait surface to
implement correctly (log reader/storage, state machine, snapshot
builder, network factory + RPC server), an API that is still moving in
0.10.x (pin the version), and snapshot/restore design for segment
files (see §5).

raft-rs remains a credible fallback if OpenRaft’s managed model fights
the dispatcher integration, at the price of owning the engine loop,
message routing between processes, and hardstate/log atomicity.

**Resolution of the earlier recommendation conflict:** §3 previously
left “Raft library preferred, home-grown acceptable as stepping stone”
open. That is now resolved: **home-grown consensus is rejected for any
production path.** The pure functions in `src/replication.rs` are kept
only as an executable specification/test oracle for the election and
reconciliation rules; they are not wired into any node path and must
not be presented as a consensus implementation.

## 3. Options evaluated

### A. Raft-as-a-library (recommended if this proceeds)

Use a maintained Raft implementation (e.g. the `raft` crate) for
election, log replication, and membership, implementing only its
storage/transport traits over our files and TCP.

Pros: the safety-critical core (election restriction, log matching,
commit rules) is battle-tested; membership changes and snapshotting are
solved problems. Cons: substantial integration — our segment/journal
files become the Raft storage and snapshot mechanism; the
payload-carrying log format, transport, supervision, and multi-process
test harness are still ours to build. Our global-sequence journal maps
cleanly onto Raft log indexes (entry index = global sequence position),
which is a genuine fit.

### B. Home-grown single-leader replication

Leader appends only; followers replicate; majority vote for election;
epoch fencing. This is a restricted Raft (leaders are sole writers per
term), and its safety reduces to three rules, now implemented as pure
tested functions in `src/replication.rs`: persistent one-vote-per-term
with term adoption, the up-to-date restriction, and majority counting —
plus log-matching append checks.

Pros: no dependency; matches the existing single-sequencer design;
the pure core is small and deterministically testable. Cons: every
subtlety (pre-vote, learner promotion, snapshot/install, membership
reconfiguration, message reordering/duplication over TCP) becomes our
bug to find. The prompt for this issue explicitly forbids home-grown
consensus without rigorous justification; **justification is not met
for other thresholds** — option B is acceptable only as a stepping
stone with the pure-core tests plus the multi-process suite below, and
option A is preferred for anything destined for production claims.

### C. Async leader→follower shipping (no quorum)

Simplest, but acks are leader-local: RPO > 0 on leader loss. Rejected
as the default; acceptable only as an explicitly labelled durability
mode, never described as HA.

**Decision (resolved in §0):** pursue A with **OpenRaft** for any
production claim. B’s pure core in `src/replication.rs` is retained
only as an executable spec/regression oracle; it is not a consensus
implementation and must not be wired into a node path. No option is
implemented beyond that core in this change.

## 5. Integration design (how OpenRaft would map onto Qune)

1. **Payload log = Raft log.** Entry payload is a versioned enum:
   `Produce { partition_hint, key, value, producer }` and
   `Consumer { journal_frame_bytes }` / `Dlq { frame_bytes }` for §2.9.
   Global sequence and per-partition offset are assigned **at apply
   time** by the state machine (log order = global order), so failover
   cannot reuse them. `RaftLogStorage` persists entries in a framed
   append-only file per node (term/index from OpenRaft’s `Entry`),
   with the same torn-tail/mid-file-corruption rules as existing
   journals; `save_vote` persists OpenRaft’s `Vote` atomically
   (temp+sync+rename, like our metadata files).
2. **State machine = existing durable apply path.** `apply()` batches:
   append records to per-partition `SegmentedLog`s, sync segments and
   sequence checkpoints once per batch, append the corresponding
   commit-journal entries, sync, then respond per entry (the
   `client_write` ack gate). Consumer entries append their framed bytes
   to the consumer journal (and DLQ entries to the DLQ file) and sync;
   the live coordinator is (re)loaded from those files whenever this
   node is leader (see §2.9). Snapshot data bundles segment files +
   journals + applied watermark + membership; install writes them
   atomically before publishing, mirroring retention-manifest recovery.
3. **Transport.** Node-to-node RPC over TCP with length-prefixed
   serialized OpenRaft v2 RPC types: append (streaming), vote, install
   snapshot, transfer-leader. One connection per peer, requests
   pipelined by OpenRaft’s replication tasks; no per-record connection
   setup on the produce path (batching stays in the leader’s apply
   pipeline and OpenRaft’s replication).
4. **Supervision.** Leadership/quorum state feeds `PipelineHealth`:
   Ready iff (leader with quorum) or (single-node mode); loss of quorum
   or step-down marks Unhealthy and stops admission — same fail-stop
   semantics as storage failures today. Cluster mode is opt-in via
   node-id/peer configuration; unset ⇒ today’s single-node behaviour
   byte-for-byte.
5. **Retention.** Gate becomes `min(local visible_end,
   replication-committed per-partition end from applied state)`;
   manifests/checkpoints on followers are derived by apply/recovery,
   never independently deleted ahead of the watermark.
6. **Expansion.** Routing epoch is a membership/config entry in the log;
   partition-count changes take effect at an exact log index (§2.11).
   The current fail-closed partition-count guard remains until that
   lands.

## 6. Landing order (each step gated on its tests)

#30 payload log store + state-machine apply + recovery/catch-up tests
(in-process cluster first) → #31 TCP transport + cluster config +
supervision → #32 consumer/DLQ/membership replication + retention
watermark → #33 multi-process harness proving §4. No step may claim
HA; the claim unlocks only when #33 passes against real processes.

## 4. Failure matrix (required scenarios → contract behaviour)

| Scenario | Behaviour under the contract |
| -------- | ---------------------------- |
| Leader crashes immediately before ack | Entry may be committed on a majority or not; producer got no ack → retries with same producer seq; dedup resolves either way. No acked data lost. |
| Leader crashes immediately after ack | Entry was majority-committed before ack → survives; new leader contains it. |
| Network partition (minority side) | Minority cannot reach majority → no commits, no acks, fail-stop. Majority side elects/continues. |
| Two competing candidates | At most one wins a term (one vote per voter per term + majority intersection); loser’s term is fenced by higher-term adoptions. |
| Delayed/stale replication messages | Term checks reject stale appends/votes; prev-log checks reject mismatched retries; idempotent re-delivery is safe. |
| Follower restarts with divergent tail | Tail beyond leader’s log is truncated on reconcile; committed prefix never truncated (majority intersection + election restriction). |
| Leader + one follower lost (3 voters) | No majority → write unavailability (correctness over availability). Reads fail-closed by default. |
| Consumer ACK races rebalance | Ownership change is a sequenced, fenced transition; ACKs from the old generation are rejected; committed progress carries over; in-flight redelivers. Today’s single-node semantics, preserved across failover by replicating the transition. |
| Retention races replication | Retention gate becomes `min(local visible_end, replication-committed watermark)`; a segment is deletable only when its entries are committed on a majority **and** the new leader is guaranteed to hold them. Manifests remain local derived state, rebuilt/reconciled from the committed watermark. |
| Membership change during recovery | Membership entries are log entries: a recovering node replays to the committed watermark before voting-serving or accepting appends; in-flight membership changes past the watermark are simply not yet effective. |

## 5. What "done" requires (prerequisite issues)

Created from this design (see GitHub):

1. Payload-carrying replication log format (v2 journal entries or a
   parallel replication log) + follower segment rebuild/truncate,
   preserving today’s local recovery semantics.
2. Inter-broker transport, cluster configuration, process supervision,
   and health integration (majority-aware readiness).
3. Consumer-state replication stream (consumer journal, DLQ, membership
   epochs) sequenced by the leader with the ack rules in §2.9–2.10.
4. Multi-process test harness (spawn 3 brokers, deterministic fault
   injection: kill/partition/delay) proving the §4 matrix.

Only after (1)–(4) pass may HA, zero-data-loss (under the stated
failure model), or multi-broker support be claimed. Online partition
expansion additionally requires epoch-versioned routing (§2.11) and is
gated on the same harness.

## 6. Non-goals and limitations

- No multi-datacenter or active-active writes.
- No exactly-once consumer processing (at-least-once remains).
- No claim that the pure core in `src/replication.rs` is a consensus
  implementation: it has no transport, no timers, no persistence of the
  log itself, and no leader/append loop. It is the tested specification
  of the election and reconciliation rules.
- Current single-node behaviour, formats, and protocols are unchanged
  by this document and the pure core.

## 7. Implemented system (issues #30-#33)

OpenRaft 0.10.2 is the consensus engine. `src/replication.rs` remains a
test oracle only and is not on any production path.

**Runner (opt-in, single-node default unchanged):**
```
QUNE_CLUSTER_PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
QUNE_CLUSTER_NODE_ID=1 QUNE_CLUSTER_INITIALIZE=1 \
qune 127.0.0.1:7878 /data/node1
```
Static voter set only (odd count >= 3, this node's id must be present);
`QUNE_CLUSTER_INITIALIZE=1` on exactly one node for first boot.

**Write path:** dispatcher lane assigns sequence/provisional offset ->
coordinator proposes payload to Raft -> state machine appends segment,
syncs, appends+syncs commit journal, advances visibility, persists
applied meta -> only then producer ACK. The lane does **not** append
locally in cluster mode (no double-write). Each coordinator journal
batch is one Raft entry (atomic across replicas for that batch; a
rebalance fencing several partitions appends one entry per partition,
so it is not atomic as a whole); DLQ entry
replicates strictly before its resolution frame. Retention in cluster
mode clamps to the replicated applied end and refuses to run without
quorum.

**Failure model proved by tests:** in-process 3-node Raft
(`tests/cluster_spike.rs`: replication, dedup, leader failover) and
real-process harness (`tests/multi_process_harness.rs` +
`tests/cluster_failures.rs`: start, leader kill/restart, repeated
leader failure, minority-partition produce refusal).

**Phase 2 additions (all real multi-process, deterministic fault
injection — framing-aware TCP proxy holding/dropping/replaying Raft
RPC between live processes, not kill-only simulation):**

| Test file | Scenario | Proves |
| --- | --- | --- |
| `tests/cluster_partitions.rs` | 2/1 partition both directions; stale former leader produce attempts; dropped/delayed/replayed RPCs; lagging follower catch-up; ACK-boundary kill (kill after ACK, retry same producer seq) | minority never ACKs; majority keeps committing; dedup returns DUPLICATE not reuse; no divergent committed histories after heal |
| `tests/cluster_consumers.rs` | consumer join/fetch/ack across leader kill; stale-generation fencing; DLQ nack loop to `DELIVERY_DEAD_LETTERED`; leave + ownership transfer | acked offsets never redeliver; at-least-once redelivery of unacked; DLQ frame present on **every** node's `dead-letter.journal` before resolution; old-epoch heartbeat fenced |
| `tests/cluster_snapshots.rs` | isolate lagging follower, produce 1,160 entries past `LogsSinceLast(1000)`, heal + restart follower, restart leader | snapshot/compaction + rejoin preserve full history; no global sequence reuse (1,171 fetched, all distinct); old seqs never re-commit |

Product fixes required by those proofs: SM-authoritative
sequence/offset/duplicate adoption on failover (`8080cd8`); bounded
`propose` retry across election transients (`8080cd8`); group
responses carry per-partition generations v2 (`2a76b04`); session
release durable+replicated and rebalance reactivation of
owned-but-inactive partitions after failover (`2a76b04`); log-store
purge rewrite fix (Windows append-handle `ERROR_ACCESS_DENIED` killed
RaftCore at first purge) and `allow_log_reversion` (`f5afedc`).

**Benchmarks (Phase 2, same machine, release build):**
`src/bin/cluster_bench.rs` drives a closed-loop sequential producer
through `ClusterNode::propose` on an in-process 3-node cluster —
every ACK waits for majority commit + apply. 2,000 records:
~49 rec/s, p50 ≈ 19 ms, p95 ≈ 30 ms, p99 ≈ 39 ms (one repeat run
saw 3 transient election-race errors after 800 ms backoff retries
exhausted; treat p99 with care). Failover recovery (leader shutdown
→ next successful ACK): ≈ 4 s. Replication convergence after burst:
&lt; 4 ms. Single-node reference (Phase 1, `v2_production_bench
--quick`, concurrent producers): ~285–302 rec/s, p50 ≈ 15 ms —
**different concurrency model**, so compare latencies, not raw
throughput: cluster mode adds a majority round-trip per produce.
In-process nodes share one CPU; multi-host numbers will differ.
No zero-loss HA claim is made beyond the tested scenarios above.
