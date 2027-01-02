# Partitioning, ordering, and consumer-group rebalancing

Issue #19. This document distinguishes four concepts that are easy to
conflate, states the ordering guarantees precisely, and describes the
single-node consumer-group coordination implemented in
`ConsumerCoordinator`, plus leader-based multi-broker coordination in
cluster mode (see `docs/REPLICATION.md`): consumer transitions are
replicated through the Raft log and only the leader serves consumer
protocol operations; follower-connected consumer clients are rejected
and must reconnect to the leader. Partition expansion remains
unimplemented; see the boundary section at the end.

## Four different things

| Concept | What it is | Scope |
| ------- | ---------- | ----- |
| Execution lane | A worker task in the dispatcher that appends to one partition's log. Process-local scheduling; lanes do not own data semantics. | one process |
| Log partition | A durable append-only log (`PartitionId`) with its own offsets, segments, retention manifest, and consumer state. Today partition id == lane index at startup. | durable, one broker |
| Consumer-group ownership | Which group member currently owns a partition for consuming, fenced by a per-partition generation. | coordinator (single-node) |
| Broker membership | Which processes serve a group of brokers. Static odd voter set configured at boot (`docs/REPLICATION.md`); one process per storage root. | cluster mode |

`lane_count` in `DispatcherConfig` therefore sets both the lane pool size
and the partition count, and routing is `lane_for_key(key) mod lane_count`
(FNV-1a hash). Because partition identity is durable, the partition count
is now recorded at first startup in `partition-count.meta` (storage
root) and **changing it on existing data fails closed** with
`PartitionCountChanged`. Restarts must use the same count. This prevents
the silent key-remapping and ordering violations a count change would
otherwise cause.

## Ordering guarantees

- **Per-key ordering**: all records with the same key hash to the same
  partition (for a fixed partition count) and are appended in producer
  order. A consumer processing one partition in offset order sees
  per-key order. This holds only while the partition count is unchanged.
- **Per-partition ordering**: offsets within a partition increase in
  append order; reliable consumers may ACK out of order, but the
  committed offset only advances contiguously, and redelivery is
  per-partition.
- **Global commit ordering**: the commit journal assigns a single
  contiguous global sequence and commits in that order (reorder buffer).
  Producers acked in global order. Consumers do **not** observe a global
  order across partitions — there is no cross-partition sequencing in
  fetch responses, and none should be assumed.
- **Changing partition count** (migration, below) is the only operation
  that can change per-key routing; it is an explicit offline procedure,
  never a silent restart change.

## Consumer-group coordination (single-node)

Implemented in `ConsumerCoordinator` (no producer hot-path impact;
membership work is journaled consumer state, heartbeats are in-memory):

- **Membership**: `join_group(group, member_id, partitions)`,
  `heartbeat(group, member_id, epoch)`, `leave_group(...)`,
  `group_members(group)`. Member/group ids validated like group ids.
- **Assignment**: deterministic range assignment over lexicographically
  sorted member ids × sorted partitions (contiguous ranges, earlier
  members take the remainder). Recomputed on every membership change.
- **Epochs**: a per-group epoch increments on every membership change
  (join/leave/expiry). Heartbeat/leave must present the current epoch;
  stale epochs are rejected (`StaleSession`).
- **Leases**: each member heartbeats its last-activity timestamp
  (in memory). Expiry is evaluated lazily on join/heartbeat/leave: a
  member silent longer than `member_lease_ms` (default 10 s,
  `QUNE_CONSUMER_MEMBER_LEASE_MS`) is removed and its partitions are
  reassigned. There is no background timer task. After a broker restart,
  leases restart from recovery time and members must heartbeat/rejoin —
  membership and epochs themselves are durable (journal kinds 12/13,
  rebuilt on recovery, preserved across journal compaction).
- **Fencing**: whenever a partition's owner changes (including to
  unassigned and back), the coordinator journals a new per-partition
  session generation and revokes in-flight deliveries. Fetch/ACK/NACK
  must present the current generation, so a stale owner cannot commit,
  ACK, or suppress redelivery. No two members can be the current owner
  of the same partition (single coordinator mutex + generation check).
- **Progress preservation**: committed offsets are untouched by
  rebalancing; in-flight deliveries of the old owner become retryable
  (attempt counts preserved) and are redelivered to the new owner.
- **Disconnect = member failure**: on TCP disconnect the server leaves
  every group joined on that connection, triggering reassignment.
- **Legacy sessions**: the pre-#19 single-partition `JoinGroup` still
  works. A legacy join steals that partition from group assignment
  (generation bump fences the member); a group join fences legacy
  sessions the same way. Mixing both modes for one group/partition is
  supported only in that last-writer-wins fenced sense — prefer one mode
  per group.
- **Retention interaction**: retention pinning uses each group's
  per-partition committed offsets regardless of owner; expired *members*
  do not release the group's pin (group committed offsets still pin
  until the retention group-expiry policy applies), so rebalancing
  cannot cause retention to delete uncommitted records.

Protocol: opcodes 0x48–0x4D (`JoinGroupV2` with partition count,
`Heartbeat`, `LeaveGroup`, and responses carrying epoch + owned
partitions). Reliable fetch/ACK/NACK are unchanged and remain
generation-fenced per partition.

## Partition expansion / migration strategy

Online expansion is **not** implemented, because `hash(key) mod N`
remapping would split existing keys across partitions and break
per-key ordering unless routing is epoch-versioned per key range — a
data-format change requiring its own design and migration. The safe
procedure today is offline:

1. Stop producers; drain (all admitted work acked or rejected, pipeline
   stopped cleanly). Consumers record committed offsets per group.
2. Restart with the new `lane_count` only after deleting/reinitialising
   the storage root **or** after an explicit offline rewrite that
   replays records into the new partition layout preserving per-key
   order (tooling not yet provided). Because of the partition-count
   guard, step 2 on an existing root fails closed until the root is
   migrated/replaced — that failure is the intended safety net.
3. Restart consumers; groups resume from committed offsets where
   partitions map 1:1, otherwise they must be reset deliberately
   (documented, operator-visible), never silently.

A future online expansion design (epoch-stamped routing table persisted
with the commit journal, dual-read during cutover) is follow-up work,
gated on the replication foundation.

## Benchmarks

Membership operations are O(members + partitions) in-memory work plus
one journal sync per membership *change* (heartbeats are not journaled);
they are off the producer path. The skewed-key production benchmark
behaviour is unchanged from the pre-#19 baseline (hot partitions merely
have longer lanes; `lane_for_key` skew is visible in existing bench
output). No throughput improvement is claimed; consumer-side scaling
within one broker is bounded by the single coordinator mutex and
per-partition delivery, which is a documented single-node limit.

## Distributed boundary (follow-up)

The coordinator itself remains single-process per leadership term. In
cluster mode (Issue #28), that leader coordinator's transitions are
replicated through the Raft log, membership/ownership epochs are
durable across failover, and followers reject consumer protocol
operations (clients reconnect to the leader). Cross-process leases are
leader-local heartbeats over replicated membership state, not a
separate lease service. Partition expansion with an epoch-versioned
routing change is not implemented: the partition count fixed at first
boot is guarded against silent remapping, and increasing it requires
the migration design in `docs/REPLICATION.md` §2.11.
