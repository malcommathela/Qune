use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Number of batch-size histogram buckets (powers of two-ish boundaries).
pub const BATCH_BUCKETS: usize = 7;
/// Batch-size bucket upper bounds: 1, 2, 4, 8, 16, 32, 64, >64(last).
pub const BATCH_BUCKET_BOUNDS: [usize; BATCH_BUCKETS] = [1, 2, 4, 8, 16, 32, 64];

#[derive(Debug)]
pub struct Metrics {
    pub connections_accepted: AtomicU64,
    pub connections_rejected: AtomicU64,
    pub frames_received: AtomicU64,
    pub frames_rejected: AtomicU64,
    pub receiver_closed: AtomicU64,
    pub records_admitted: AtomicU64,
    pub records_retired: AtomicU64,
    pub journal_batches: AtomicU64,
    pub idle_timeouts: AtomicU64,
    /// Gauge: connections currently holding a semaphore permit.
    pub active_connections: AtomicU64,
    pub duplicate_produces: AtomicU64,
    pub out_of_order_produces: AtomicU64,
    pub fetch_requests: AtomicU64,
    pub fetch_records_served: AtomicU64,
    /// Fatal pipeline failures (lane/coordinator/storage); >0 ⇒ unhealthy.
    pub pipeline_failures: AtomicU64,
    // --- Phase 2 (#13) pipeline-stage timing. All are accumulated
    // (total ns + sample count) only when metrics are attached to the
    // dispatcher; means are total/count. See `stage_means_us()`.
    /// Lane batch *collection* wait (pure deadline wait, #14) — kept
    /// separate from `lane_append_ns` (append calls) and `lane_sync_ns`.
    pub lane_collect_ns: AtomicU64,
    pub lane_collect_samples: AtomicU64,
    pub lane_append_ns: AtomicU64,
    pub lane_append_samples: AtomicU64,
    pub lane_sync_ns: AtomicU64,
    pub lane_sync_samples: AtomicU64,
    pub completion_channel_wait_ns: AtomicU64,
    pub completion_channel_wait_samples: AtomicU64,
    pub journal_sync_ns: AtomicU64,
    pub journal_sync_samples: AtomicU64,
    /// Issue #15: journal write (append) time split from sync time, and
    /// one recovery-timing sample per open (not per record).
    pub journal_append_ns: AtomicU64,
    pub journal_append_samples: AtomicU64,
    pub journal_recovery_ns: AtomicU64,
    pub journal_recovery_samples: AtomicU64,
    pub dedup_sync_ns: AtomicU64,
    pub dedup_sync_samples: AtomicU64,
    pub lane_batches: AtomicU64,
    pub lane_batch_records: AtomicU64,
    pub journal_batch_records_total: AtomicU64,
    pub lane_batch_size_hist: [AtomicU64; BATCH_BUCKETS],
    pub journal_batch_size_hist: [AtomicU64; BATCH_BUCKETS],
    pub consumer_delivered: AtomicU64,
    pub consumer_acks: AtomicU64,
    pub consumer_nacks: AtomicU64,
    pub consumer_redeliveries: AtomicU64,
    pub consumer_expired: AtomicU64,
    pub consumer_retry_attempts: AtomicU64,
    pub consumer_dlq_writes: AtomicU64,
    pub consumer_dlq_failures: AtomicU64,
    pub consumer_fencing_failures: AtomicU64,
    pub consumer_duplicate_acks: AtomicU64,
    pub consumer_invalid_deliveries: AtomicU64,
    pub consumer_session_joins: AtomicU64,
    pub consumer_committed_advancement: AtomicU64,
    pub consumer_in_flight: AtomicU64,
    pub retention_runs: AtomicU64,
    pub retention_failures: AtomicU64,
    pub segments_deleted: AtomicU64,
    pub bytes_reclaimed: AtomicU64,
    pub segments_blocked_by_consumer: AtomicU64,
    pub segments_blocked_by_durability: AtomicU64,
    pub segments_blocked_by_policy: AtomicU64,
    pub storage_bytes: AtomicU64,
    pub retained_bytes: AtomicU64,
    pub retained_segments: AtomicU64,
    pub oldest_retained_offset: AtomicU64,
    pub newest_durable_offset: AtomicU64,
    pub ingress_depth: AtomicU64,
    pub lane_depths: [AtomicU64; 64],
    pub reorder_outstanding: AtomicU64,
    pub window_full_total: AtomicU64,
    pub cluster_leader: AtomicU64,
    pub cluster_quorum_available: AtomicU64,
    pub cluster_propose_errors: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetricsSnapshot {
    pub connections_accepted: u64,
    pub connections_rejected: u64,
    pub frames_received: u64,
    pub frames_rejected: u64,
    pub receiver_closed: u64,
    pub records_admitted: u64,
    pub records_retired: u64,
    pub journal_batches: u64,
    pub idle_timeouts: u64,
    pub active_connections: u64,
    /// retired - admitted (saturating); >0 only transiently in flight.
    pub in_flight: u64,
    /// admitted records not yet retired at snapshot time.
    pub lag_records: u64,
    pub duplicate_produces: u64,
    pub out_of_order_produces: u64,
    pub fetch_requests: u64,
    pub fetch_records_served: u64,
    pub pipeline_failures: u64,
    pub consumer_delivered: u64,
    pub consumer_acks: u64,
    pub consumer_nacks: u64,
    pub consumer_redeliveries: u64,
    pub consumer_expired: u64,
    pub consumer_retry_attempts: u64,
    pub consumer_dlq_writes: u64,
    pub consumer_dlq_failures: u64,
    pub consumer_fencing_failures: u64,
    pub consumer_duplicate_acks: u64,
    pub consumer_invalid_deliveries: u64,
    pub consumer_session_joins: u64,
    pub consumer_committed_advancement: u64,
    pub consumer_in_flight: u64,
    pub retention_runs: u64,
    pub retention_failures: u64,
    pub segments_deleted: u64,
    pub bytes_reclaimed: u64,
    pub segments_blocked_by_consumer: u64,
    pub segments_blocked_by_durability: u64,
    pub segments_blocked_by_policy: u64,
    pub storage_bytes: u64,
    pub retained_bytes: u64,
    pub retained_segments: u64,
    pub oldest_retained_offset: u64,
    pub newest_durable_offset: u64,
    pub ingress_depth: u64,
    pub lane_depth_total: u64,
    pub reorder_outstanding: u64,
    pub window_full_total: u64,
    pub cluster_leader: u64,
    pub cluster_quorum_available: u64,
    pub cluster_propose_errors: u64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            connections_accepted: AtomicU64::new(0),
            connections_rejected: AtomicU64::new(0),
            frames_received: AtomicU64::new(0),
            frames_rejected: AtomicU64::new(0),
            receiver_closed: AtomicU64::new(0),
            records_admitted: AtomicU64::new(0),
            records_retired: AtomicU64::new(0),
            journal_batches: AtomicU64::new(0),
            idle_timeouts: AtomicU64::new(0),
            active_connections: AtomicU64::new(0),
            duplicate_produces: AtomicU64::new(0),
            out_of_order_produces: AtomicU64::new(0),
            fetch_requests: AtomicU64::new(0),
            fetch_records_served: AtomicU64::new(0),
            pipeline_failures: AtomicU64::new(0),
            lane_collect_ns: AtomicU64::new(0),
            lane_collect_samples: AtomicU64::new(0),
            lane_append_ns: AtomicU64::new(0),
            lane_append_samples: AtomicU64::new(0),
            lane_sync_ns: AtomicU64::new(0),
            lane_sync_samples: AtomicU64::new(0),
            completion_channel_wait_ns: AtomicU64::new(0),
            completion_channel_wait_samples: AtomicU64::new(0),
            journal_sync_ns: AtomicU64::new(0),
            journal_sync_samples: AtomicU64::new(0),
            journal_append_ns: AtomicU64::new(0),
            journal_append_samples: AtomicU64::new(0),
            journal_recovery_ns: AtomicU64::new(0),
            journal_recovery_samples: AtomicU64::new(0),
            dedup_sync_ns: AtomicU64::new(0),
            dedup_sync_samples: AtomicU64::new(0),
            lane_batches: AtomicU64::new(0),
            lane_batch_records: AtomicU64::new(0),
            journal_batch_records_total: AtomicU64::new(0),
            lane_batch_size_hist: std::array::from_fn(|_| AtomicU64::new(0)),
            journal_batch_size_hist: std::array::from_fn(|_| AtomicU64::new(0)),
            consumer_delivered: AtomicU64::new(0),
            consumer_acks: AtomicU64::new(0),
            consumer_nacks: AtomicU64::new(0),
            consumer_redeliveries: AtomicU64::new(0),
            consumer_expired: AtomicU64::new(0),
            consumer_retry_attempts: AtomicU64::new(0),
            consumer_dlq_writes: AtomicU64::new(0),
            consumer_dlq_failures: AtomicU64::new(0),
            consumer_fencing_failures: AtomicU64::new(0),
            consumer_duplicate_acks: AtomicU64::new(0),
            consumer_invalid_deliveries: AtomicU64::new(0),
            consumer_session_joins: AtomicU64::new(0),
            consumer_committed_advancement: AtomicU64::new(0),
            consumer_in_flight: AtomicU64::new(0),
            retention_runs: AtomicU64::new(0),
            retention_failures: AtomicU64::new(0),
            segments_deleted: AtomicU64::new(0),
            bytes_reclaimed: AtomicU64::new(0),
            segments_blocked_by_consumer: AtomicU64::new(0),
            segments_blocked_by_durability: AtomicU64::new(0),
            segments_blocked_by_policy: AtomicU64::new(0),
            storage_bytes: AtomicU64::new(0),
            retained_bytes: AtomicU64::new(0),
            retained_segments: AtomicU64::new(0),
            oldest_retained_offset: AtomicU64::new(0),
            newest_durable_offset: AtomicU64::new(0),
            ingress_depth: AtomicU64::new(0),
            lane_depths: std::array::from_fn(|_| AtomicU64::new(0)),
            reorder_outstanding: AtomicU64::new(0),
            window_full_total: AtomicU64::new(0),
            cluster_leader: AtomicU64::new(0),
            cluster_quorum_available: AtomicU64::new(0),
            cluster_propose_errors: AtomicU64::new(0),
        }
    }
}

fn observe_batch_size(hist: &[AtomicU64; BATCH_BUCKETS], size: usize) {
    let mut idx = BATCH_BUCKETS - 1;
    for (i, bound) in BATCH_BUCKET_BOUNDS.iter().enumerate() {
        if size <= *bound {
            idx = i;
            break;
        }
    }
    hist[idx].fetch_add(1, Ordering::Relaxed);
}

fn snapshot_hist(hist: &[AtomicU64; BATCH_BUCKETS]) -> [u64; BATCH_BUCKETS] {
    std::array::from_fn(|i| hist[i].load(Ordering::Relaxed))
}
impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Accumulate one stage timing sample (nanoseconds). Cheap: two
    /// relaxed atomic adds; callers only invoke when metrics are attached.
    pub fn stage_observe(&self, total_ns: &AtomicU64, samples: &AtomicU64, elapsed: Duration) {
        total_ns.fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed);
        samples.fetch_add(1, Ordering::Relaxed);
    }

    pub fn observe_lane_batch(&self, size: usize) {
        self.lane_batches.fetch_add(1, Ordering::Relaxed);
        self.lane_batch_records
            .fetch_add(size as u64, Ordering::Relaxed);
        observe_batch_size(&self.lane_batch_size_hist, size);
    }

    pub fn observe_journal_batch(&self, size: usize) {
        self.journal_batch_records_total
            .fetch_add(size as u64, Ordering::Relaxed);
        observe_batch_size(&self.journal_batch_size_hist, size);
    }

    /// Mean lane collection wait in microseconds (pure deadline wait; zero
    /// samples ⇒ 0.0). Distinct from append/sync stage means.
    pub fn lane_collect_mean_us(&self) -> f64 {
        let n = self.lane_collect_samples.load(Ordering::Relaxed);
        if n == 0 {
            0.0
        } else {
            self.lane_collect_ns.load(Ordering::Relaxed) as f64 / n as f64 / 1000.0
        }
    }

    /// Mean stage latencies in microseconds: (lane append, lane sync,
    /// completion-channel (journal) collection wait per batch, journal sync, dedup sync).
    pub fn stage_means_us(&self) -> (f64, f64, f64, f64, f64) {
        fn mean(total: &AtomicU64, samples: &AtomicU64) -> f64 {
            let n = samples.load(Ordering::Relaxed);
            if n == 0 {
                0.0
            } else {
                total.load(Ordering::Relaxed) as f64 / n as f64 / 1000.0
            }
        }
        (
            mean(&self.lane_append_ns, &self.lane_append_samples),
            mean(&self.lane_sync_ns, &self.lane_sync_samples),
            mean(
                &self.completion_channel_wait_ns,
                &self.completion_channel_wait_samples,
            ),
            mean(&self.journal_sync_ns, &self.journal_sync_samples),
            mean(&self.dedup_sync_ns, &self.dedup_sync_samples),
        )
    }

    pub fn lane_batch_hist(&self) -> [u64; BATCH_BUCKETS] {
        snapshot_hist(&self.lane_batch_size_hist)
    }

    pub fn journal_batch_hist(&self) -> [u64; BATCH_BUCKETS] {
        snapshot_hist(&self.journal_batch_size_hist)
    }

    pub fn inc(&self, counter: &AtomicU64) {
        // (kept for existing call sites)
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_n(&self, counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    pub fn dec(&self, counter: &AtomicU64) {
        counter.fetch_sub(1, Ordering::Relaxed);
    }

    /// Prometheus-text rendering (stable names; safe to scrape).
    pub fn prometheus(&self) -> String {
        let s = self.snapshot();
        let mut out = String::new();
        for (name, help, val) in [
            (
                "qune_connections_accepted_total",
                "Accepted TCP connections",
                s.connections_accepted,
            ),
            (
                "qune_connections_rejected_total",
                "Connections rejected at limit",
                s.connections_rejected,
            ),
            (
                "qune_frames_received_total",
                "Frames decoded",
                s.frames_received,
            ),
            (
                "qune_frames_rejected_total",
                "Frames rejected",
                s.frames_rejected,
            ),
            (
                "qune_receiver_closed_total",
                "Ingress sends failed because the receiver was closed",
                s.receiver_closed,
            ),
            (
                "qune_duplicate_produces_total",
                "Duplicate producer retries",
                s.duplicate_produces,
            ),
            (
                "qune_out_of_order_produces_total",
                "Out-of-order producer sequences rejected",
                s.out_of_order_produces,
            ),
            (
                "qune_fetch_requests_total",
                "Fetch requests served",
                s.fetch_requests,
            ),
            (
                "qune_fetch_records_served_total",
                "Records served by fetch",
                s.fetch_records_served,
            ),
            (
                "qune_ingress_depth",
                "Messages waiting at ingress (last sample)",
                s.ingress_depth,
            ),
            (
                "qune_lane_depth_total",
                "Messages waiting in lanes (last sample, summed)",
                s.lane_depth_total,
            ),
            (
                "qune_reorder_outstanding",
                "Records in the reorder window (last sample)",
                s.reorder_outstanding,
            ),
            (
                "qune_window_full_total",
                "Admissions stalled on a full reorder window",
                s.window_full_total,
            ),
            (
                "qune_cluster_leader",
                "1 when this node is the current Raft leader",
                s.cluster_leader,
            ),
            (
                "qune_cluster_quorum_available",
                "1 when this leader has acked a quorum within 3s",
                s.cluster_quorum_available,
            ),
            (
                "qune_cluster_propose_errors_total",
                "Raft client_write proposals that failed after retries",
                s.cluster_propose_errors,
            ),
            (
                "qune_records_admitted_total",
                "Records assigned a sequence",
                s.records_admitted,
            ),
            (
                "qune_records_retired_total",
                "Records durably committed (journal synced)",
                s.records_retired,
            ),
            (
                "qune_journal_batches_total",
                "Commit journal batches synced",
                s.journal_batches,
            ),
            (
                "qune_idle_timeouts_total",
                "Connections closed on idle timeout",
                s.idle_timeouts,
            ),
            (
                "qune_active_connections",
                "Connections currently open",
                s.active_connections,
            ),
            (
                "qune_lag_records",
                "Admitted but not yet retired",
                s.lag_records,
            ),
            (
                "qune_pipeline_failures_total",
                "Fatal pipeline failures (unhealthy when > 0)",
                s.pipeline_failures,
            ),
            (
                "qune_consumer_delivered_total",
                "Records delivered to consumers",
                s.consumer_delivered,
            ),
            (
                "qune_consumer_acks_total",
                "Deliveries acknowledged",
                s.consumer_acks,
            ),
            (
                "qune_consumer_nacks_total",
                "Deliveries negatively acknowledged",
                s.consumer_nacks,
            ),
            (
                "qune_consumer_redeliveries_total",
                "Deliveries that were retries (attempt > 1)",
                s.consumer_redeliveries,
            ),
            (
                "qune_consumer_expired_total",
                "Deliveries expired by ack timeout",
                s.consumer_expired,
            ),
            (
                "qune_consumer_retry_attempts_total",
                "Deliveries scheduled for retry",
                s.consumer_retry_attempts,
            ),
            (
                "qune_consumer_dlq_writes_total",
                "Durable dead-letter writes",
                s.consumer_dlq_writes,
            ),
            (
                "qune_consumer_dlq_failures_total",
                "Failed dead-letter writes",
                s.consumer_dlq_failures,
            ),
            (
                "qune_consumer_fencing_failures_total",
                "Stale-session rejected operations",
                s.consumer_fencing_failures,
            ),
            (
                "qune_consumer_duplicate_acks_total",
                "Duplicate acknowledgements",
                s.consumer_duplicate_acks,
            ),
            (
                "qune_consumer_invalid_deliveries_total",
                "Invalid or stale delivery acknowledgements",
                s.consumer_invalid_deliveries,
            ),
            (
                "qune_consumer_session_joins_total",
                "Consumer session joins",
                s.consumer_session_joins,
            ),
            (
                "qune_consumer_committed_advancement_total",
                "Committed offset records advanced",
                s.consumer_committed_advancement,
            ),
            (
                "qune_consumer_in_flight",
                "Deliveries currently in flight",
                s.consumer_in_flight,
            ),
            (
                "qune_retention_runs_total",
                "Retention runs attempted",
                s.retention_runs,
            ),
            (
                "qune_retention_failures_total",
                "Retention runs that failed",
                s.retention_failures,
            ),
            (
                "qune_segments_deleted_total",
                "Segments deleted by retention",
                s.segments_deleted,
            ),
            (
                "qune_bytes_reclaimed_total",
                "Bytes reclaimed by retention",
                s.bytes_reclaimed,
            ),
            (
                "qune_segments_blocked_by_consumer_total",
                "Segments blocked by consumer pins",
                s.segments_blocked_by_consumer,
            ),
            (
                "qune_segments_blocked_by_durability_total",
                "Segments blocked by durability boundary",
                s.segments_blocked_by_durability,
            ),
            (
                "qune_segments_blocked_by_policy_total",
                "Segments blocked by retention policy",
                s.segments_blocked_by_policy,
            ),
            (
                "qune_storage_bytes",
                "Total segment bytes (last retention run)",
                s.storage_bytes,
            ),
            (
                "qune_retained_bytes",
                "Retained segment bytes (last retention run)",
                s.retained_bytes,
            ),
            (
                "qune_retained_segments",
                "Retained segment count (last retention run)",
                s.retained_segments,
            ),
            (
                "qune_oldest_retained_offset",
                "Oldest retained offset (last retention run)",
                s.oldest_retained_offset,
            ),
            (
                "qune_newest_durable_offset",
                "Newest durable offset (last retention run)",
                s.newest_durable_offset,
            ),
        ] {
            let metric_type = if name.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} {metric_type}\n{name} {val}\n"
            ));
        }
        let (lane_append, lane_sync, completion_wait, journal_sync, dedup_sync) =
            self.stage_means_us();
        for (name, help, val) in [
            (
                "qune_lane_append_mean_us",
                "Mean lane append latency (microseconds)",
                lane_append,
            ),
            (
                "qune_lane_sync_mean_us",
                "Mean lane sync latency (microseconds)",
                lane_sync,
            ),
            (
                "qune_completion_collect_mean_us",
                "Mean completion batch collection wait (microseconds)",
                completion_wait,
            ),
            (
                "qune_journal_sync_mean_us",
                "Mean journal sync latency (microseconds)",
                journal_sync,
            ),
            (
                "qune_dedup_sync_mean_us",
                "Mean dedup sync latency (microseconds)",
                dedup_sync,
            ),
            (
                "qune_lane_collect_mean_us",
                "Mean lane collection wait (microseconds)",
                self.lane_collect_mean_us(),
            ),
        ] {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {val}\n"
            ));
        }
        for (name, val) in [
            (
                "qune_lane_append_samples",
                self.lane_append_samples.load(Ordering::Relaxed),
            ),
            (
                "qune_lane_sync_samples",
                self.lane_sync_samples.load(Ordering::Relaxed),
            ),
            (
                "qune_journal_sync_samples",
                self.journal_sync_samples.load(Ordering::Relaxed),
            ),
            (
                "qune_journal_append_samples",
                self.journal_append_samples.load(Ordering::Relaxed),
            ),
        ] {
            out.push_str(&format!(
                "# HELP {name} timing samples\n# TYPE {name} counter\n{name} {val}\n"
            ));
        }
        out
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let admitted = self.records_admitted.load(Ordering::Relaxed);
        let retired = self.records_retired.load(Ordering::Relaxed);
        let lag = admitted.saturating_sub(retired);
        MetricsSnapshot {
            connections_accepted: self.connections_accepted.load(Ordering::Relaxed),
            connections_rejected: self.connections_rejected.load(Ordering::Relaxed),
            frames_received: self.frames_received.load(Ordering::Relaxed),
            frames_rejected: self.frames_rejected.load(Ordering::Relaxed),
            receiver_closed: self.receiver_closed.load(Ordering::Relaxed),
            records_admitted: admitted,
            records_retired: retired,
            journal_batches: self.journal_batches.load(Ordering::Relaxed),
            idle_timeouts: self.idle_timeouts.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            in_flight: lag,
            lag_records: lag,
            duplicate_produces: self.duplicate_produces.load(Ordering::Relaxed),
            out_of_order_produces: self.out_of_order_produces.load(Ordering::Relaxed),
            fetch_requests: self.fetch_requests.load(Ordering::Relaxed),
            fetch_records_served: self.fetch_records_served.load(Ordering::Relaxed),
            pipeline_failures: self.pipeline_failures.load(Ordering::Relaxed),
            consumer_delivered: self.consumer_delivered.load(Ordering::Relaxed),
            consumer_acks: self.consumer_acks.load(Ordering::Relaxed),
            consumer_nacks: self.consumer_nacks.load(Ordering::Relaxed),
            consumer_redeliveries: self.consumer_redeliveries.load(Ordering::Relaxed),
            consumer_expired: self.consumer_expired.load(Ordering::Relaxed),
            consumer_retry_attempts: self.consumer_retry_attempts.load(Ordering::Relaxed),
            consumer_dlq_writes: self.consumer_dlq_writes.load(Ordering::Relaxed),
            consumer_dlq_failures: self.consumer_dlq_failures.load(Ordering::Relaxed),
            consumer_fencing_failures: self.consumer_fencing_failures.load(Ordering::Relaxed),
            consumer_duplicate_acks: self.consumer_duplicate_acks.load(Ordering::Relaxed),
            consumer_invalid_deliveries: self.consumer_invalid_deliveries.load(Ordering::Relaxed),
            consumer_session_joins: self.consumer_session_joins.load(Ordering::Relaxed),
            consumer_committed_advancement: self
                .consumer_committed_advancement
                .load(Ordering::Relaxed),
            consumer_in_flight: self.consumer_in_flight.load(Ordering::Relaxed),
            retention_runs: self.retention_runs.load(Ordering::Relaxed),
            retention_failures: self.retention_failures.load(Ordering::Relaxed),
            segments_deleted: self.segments_deleted.load(Ordering::Relaxed),
            bytes_reclaimed: self.bytes_reclaimed.load(Ordering::Relaxed),
            segments_blocked_by_consumer: self.segments_blocked_by_consumer.load(Ordering::Relaxed),
            segments_blocked_by_durability: self
                .segments_blocked_by_durability
                .load(Ordering::Relaxed),
            segments_blocked_by_policy: self.segments_blocked_by_policy.load(Ordering::Relaxed),
            storage_bytes: self.storage_bytes.load(Ordering::Relaxed),
            retained_bytes: self.retained_bytes.load(Ordering::Relaxed),
            retained_segments: self.retained_segments.load(Ordering::Relaxed),
            oldest_retained_offset: self.oldest_retained_offset.load(Ordering::Relaxed),
            newest_durable_offset: self.newest_durable_offset.load(Ordering::Relaxed),
            ingress_depth: self.ingress_depth.load(Ordering::Relaxed),
            lane_depth_total: self
                .lane_depths
                .iter()
                .map(|d| d.load(Ordering::Relaxed))
                .sum(),
            reorder_outstanding: self.reorder_outstanding.load(Ordering::Relaxed),
            window_full_total: self.window_full_total.load(Ordering::Relaxed),
            cluster_leader: self.cluster_leader.load(Ordering::Relaxed),
            cluster_quorum_available: self.cluster_quorum_available.load(Ordering::Relaxed),
            cluster_propose_errors: self.cluster_propose_errors.load(Ordering::Relaxed),
        }
    }
}
