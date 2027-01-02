# Phase 4 hardening (Issue #6)

Operational limits, observability, deterministic fuzz/stress coverage, and
reproducible benchmarks for qune. Semantics are unchanged from
[docs/DURABILITY.md](DURABILITY.md): producer acks fire only after the lane
segment and the commit journal entry are synced; consumer delivery is
at-least-once behind the durable watermark.

## Limits and admission control

- **Connection limit** — `ServerConfig::max_connections` (default 128,
  `QUNE_MAX_CONNECTIONS` in the binary). A `tokio::sync::Semaphore` permit
  is held for the life of each connection; excess connections are accepted at
  the TCP level and immediately dropped (counted, see below) rather than
  queued unboundedly.
- **Idle timeout** — `ServerConfig::idle_timeout` (`QUNE_IDLE_TIMEOUT_SECS`
  in the binary, unset by default). A connection that produces no complete
  frame within the window is closed and the timeout is counted. The read is
  raced against the timer, so a partial frame at expiry is discarded.
- **Bounded everything downstream** (unchanged, now exercised under stress):
  ingress channel, per-lane queues, completion channel, and the reorder
  buffer's outstanding window. A full window blocks admission — that is the
  backpressure path, not an error.
- **Frame limits** — `FrameLimits` (max frame/key size) validated before any
  body allocation; see [README](../README.md#protocol-v1).

## Graceful shutdown

Setting the shared `watch<bool>` shutdown flag stops the accept loop; each
connection handler exits at its next read/send boundary (a frame already
read but not yet forwarded may be dropped uncounted; v2 produce/commit
operations already admitted drain to their durable result), and only then
is ingress dropped. Handlers that exceed the 30s join timeout are aborted.
The binary handles SIGTERM (Unix) as well as Ctrl-C. The dispatcher drains:
all accepted records complete their lane append + journal sync and fire acks
before `spawn_dispatcher_with_acks` returns. Records still only inside a TCP
socket buffer when the client disconnects are not accepted and cannot be
acked — that boundary is explicit, matching the fire-and-forget wire
protocol (no producer-side ack on the socket; see Limitations).

Verified by `shutdown_during_active_workload_drains_accepted_records`
(drop ingress mid-flight, assert every accepted record acked and the task
exits) and the existing `graceful_shutdown_with_idle_client`.

## Metrics and tracing

`qune::metrics::Metrics` (lock-free `AtomicU64` counters, `Relaxed`
ordering — each is a pure counter/gauge, no cross-counter invariant except
`lag_records = admitted - retired` computed at snapshot):

| Counter | Meaning |
|---|---|
| `connections_accepted` / `connections_rejected` | TCP accepts; drops at the connection limit |
| `active_connections` | gauge: handlers currently holding a permit |
| `frames_received` / `frames_rejected` | decoded frames; parse errors that closed a connection |
| `idle_timeouts` | connections closed by the idle timer |
| `receiver_closed` | sends attempted after the dispatcher exited |
| `records_admitted` | records assigned a global sequence |
| `records_retired` | records durably committed (journal synced) |
| `journal_batches` | commit journal sync batches (group-commit efficiency signal) |
| `lag_records` (snapshot) | admitted − retired at snapshot time |

`Metrics::prometheus()` renders all of them in Prometheus text format
(`qune_*`). Wire it into `DispatcherConfig::metrics` and
`ServerConfig::metrics`; the shipped binary sets both and prints a snapshot
at exit (`QUNE_MAX_CONNECTIONS`, `QUNE_IDLE_TIMEOUT_SECS` — default 60s — and
`QUNE_WRITE_TIMEOUT_SECS` — default 30s — env vars). The Prometheus surface
also exports sampled gauges (`qune_ingress_depth`, `qune_lane_depth_total`,
`qune_reorder_outstanding`), `qune_window_full_total`, fetch/duplicate/
receiver-closed counters, and per-stage mean latencies with sample counts
(`qune_lane_sync_mean_us`, `qune_journal_sync_mean_us`, …). All series are
label-free, so cardinality is bounded by construction. There is still no
HTTP metrics endpoint in the binary; `prometheus()` is a library API.

Structured tracing uses `tracing` + `tracing-subscriber` (`RUST_LOG`-style
filtering via the subscriber default; journal recovery, frame rejections,
connection-limit drops and idle closes are logged with fields). Logs carry
identifiers (group/member ids, peer addresses, offsets) but never key/value
payloads.

Consumer lag per group/partition remains available in-process via
`GroupReader::lag()` (legacy) and `ConsumerCoordinator::lag()` (reliable
groups; visible end − committed offset). It is not exported as a Prometheus
series because group ids are unbounded labels.

## Deterministic fuzz / stress (tests/hardening.rs)

No external fuzz crates; a fixed-seed xorshift PRNG keeps runs reproducible:

- **Frame parser**: 4,000 mutated/truncated/random inputs — must never panic
  or hang, and anything accepted must round-trip through encode/read.
- **Protocol-v2 parsers + journal recovery**: 4,000 mutated produce/fetch/
  commit bodies and 200 mutated commit-journal files — parse/open must
  return a value or an error, never panic, and a recovered journal watermark
  never exceeds the valid prefix.
- **Storage recovery**: 300 single-byte corruptions of a real segment —
  `LogReader`/`SegmentedLog` must yield either the exact valid prefix
  (offsets/sequences/values checked) or a hard error. Corruption in a sealed
  segment or mid-file is never silently skipped (also covered by the
  Phase-1 fault-injection tests).
- **Stress**: 4 concurrent producers × 50 records through a tiny reorder
  window (8) and lane capacity (2) — acks arrive exactly once in sequence
  order, per-key order holds in storage, and a restart continues sequences
  at the next integer (no reset/wrap).
- **Shutdown mid-workload** and **connection-limit/idle-timeout** behaviour
  as described above.

Fuzz caveat: these are seeded smoke/property tests, not coverage-guided
`cargo-fuzz` runs; treat them as regression tests, and run `cargo fuzz` as a
follow-up if continuous fuzzing is wanted.

## Benchmarks

- `benches/reorder_bench.rs` (Phase 2): ring reorder buffer vs. the previous
  B-tree implementation, in-order and reverse-window.
- `benches/end_to_end_bench.rs` (this phase): real TCP producer →
  dispatcher → lane segment `sync_all` → journal `sync_all` → Ack, in waves
  of 100, 2,000 records per iteration. Prints throughput and p50/p95/p99 of
  produce→durable-ack latency per iteration.

Measured on the development machine (Windows, local disk, release):
~1,900–2,400 records/s end-to-end durable, p50 ≈ 24–33 ms, p95 ≈ 45–97 ms,
p99 ≈ 50–200 ms. The latency is dominated by per-record lane `sync_all`
calls (each lane syncs before signalling completion) and Windows fsync cost,
plus wave batching in the harness — this is a durability-bound workload, not
a CPU-bound one. Run `cargo bench --bench end_to_end_bench` on the target
hardware/disk before quoting figures elsewhere; do not compare against
non-durable (no-sync) designs as if equivalent.

## Runnable examples

```sh
cargo run -- 127.0.0.1:7878 data          # broker (Ctrl-C drains & exits)
cargo run --example producer -- 127.0.0.1:7878 orders new 5
cargo run --example consumer -- data orders-group 0
```

The consumer example opens the commit journal, seeds visibility to the
durable watermark, reads via `GroupReader`, and commits through each record.

## Limitations (unchanged, deliberate)

- Protocol v2 (since this phase) adds socket-level producer acks with
  producer identity/dedup and a TCP fetch/commit protocol — see
  [docs/DURABILITY.md](DURABILITY.md#protocol-v2-producer-dedup-over-tcp).
  Legacy v1 frames remain fire-and-forget with no dedup, so v1 producers keep
  at-least-once retry semantics. Very narrow crash window: a record whose
  commit-journal sync completed but whose dedup sync did not is committed and
  durable, but a producer retry re-accepts it (one duplicate downstream) —
  never the reverse (an acked record is always recoverable).
- No TLS/authentication yet. Consumer fetch/commit over TCP works via
  protocol v2 `Fetch`/`CommitOffset`; the in-process `GroupReader` API remains
  the rich local interface (lag introspection etc.).
- Metrics are in-process counters + Prometheus text rendering; there is no
  HTTP metrics endpoint in the binary.
- Slow-disk behaviour is bounded-backpressure (admission stalls when the
  reorder window fills) rather than shedding load; there is no deadline or
  drop policy for admitted records.
