use crate::commit::{
    Ack, CommitConfig, CommitJournal, DurableVisibility, IngressAck, IngressMessage, JournalEntry,
};
use crate::frame::RawMessage;
use crate::reorder::{Completion, CompletionEvent, ReorderBuffer, ReorderError, Retired};
use crate::storage::{LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError};
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Runs one lane worker: collects records per the validated
/// `lane_batch` policy (absolute deadline from the first record, hard size
/// bound â€” see `crate::batching`), appends them, syncs the active segment
/// ONCE, and only then publishes the batch's completions. The durability
/// ordering (append â†’ sync â†’ complete â†’ journal â†’ ack) is unchanged.
/// Collection time is metered separately from append and sync time.
#[allow(clippy::too_many_arguments)]
async fn run_lane(
    mut log: SegmentedLog,
    partition: PartitionId,
    start_offset: LogOffset,
    mut rx: mpsc::Receiver<SequencedMessage>,
    completion_tx: mpsc::Sender<CompletionEvent>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
    lane_policy: crate::batching::BatchPolicy,
    carry_payload: bool,
) -> Result<LaneOutcome, StorageError> {
    let mut last_batch_size: usize = 0;
    while let Some(first) = rx.recv().await {
        let (records, _closed, collect_elapsed) =
            crate::batching::collect_batch(first, &mut rx, &lane_policy, last_batch_size).await;
        last_batch_size = records.len();
        if let Some(m) = &metrics {
            let slot = &m.lane_depths[(partition.0 as usize) % m.lane_depths.len()];
            slot.store(rx.len() as u64, std::sync::atomic::Ordering::Relaxed);
        }
        // Stage timing: one Instant per batch, only when metrics attached.
        if let Some(m) = &metrics {
            m.stage_observe(&m.lane_collect_ns, &m.lane_collect_samples, collect_elapsed);
        }
        let append_t0 = metrics.as_ref().map(|_| tokio::time::Instant::now());
        let mut batch: Vec<(SequencedMessage, LogOffset)> = Vec::with_capacity(records.len());
        for record in records {
            if carry_payload {
                // Replication mode: Raft state machine is the ONLY writer to
                // segments/journal. Lane assigns a provisional offset only;
                // the state machine's applied offset is authoritative and is
                // returned via ProduceReplicator to the coordinator.
                let provisional = LogOffset(log.end_offset().0 + batch.len() as u64);
                batch.push((record, provisional));
            } else {
                let position = log
                    .append(record.sequence, &record.key, &record.value)
                    .await?;
                batch.push((record, position.offset));
            }
        }
        if let (Some(m), Some(t0)) = (&metrics, append_t0) {
            m.stage_observe(&m.lane_append_ns, &m.lane_append_samples, t0.elapsed());
            m.observe_lane_batch(batch.len());
        }
        // One sync covers every append above; completions are published only
        // after it returns, preserving append â sync â complete ordering.
        // Skipped in replication mode (no local append happened).
        let sync_t0 = metrics.as_ref().map(|_| tokio::time::Instant::now());
        if !carry_payload {
            log.sync_active().await?;
        }
        if let (Some(m), Some(t0)) = (&metrics, sync_t0) {
            m.stage_observe(&m.lane_sync_ns, &m.lane_sync_samples, t0.elapsed());
        }
        for (record, offset) in batch {
            let payload = if carry_payload {
                Some((record.key.clone(), record.value.clone()))
            } else {
                None
            };
            let event = CompletionEvent {
                sequence: record.sequence,
                generation: record.generation,
                completion: Completion {
                    partition,
                    visible_end: offset.inc(),
                },
                producer: record.producer,
                resp: record.resp,
                payload,
            };
            completion_tx
                .send(event)
                .await
                .map_err(|_| StorageError::Io(io::Error::other("completion channel closed")))?;
        }
    }
    Ok(LaneOutcome {
        partition,
        end_offset: log.end_offset(),
        records_appended: log.end_offset().0.saturating_sub(start_offset.0),
    })
}

#[derive(Debug)]
pub struct SequencedMessage {
    pub sequence: u64,
    pub generation: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub producer: Option<(u16, u64)>,
    pub resp: Option<tokio::sync::oneshot::Sender<IngressAck>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaneOutcome {
    pub partition: PartitionId,
    pub end_offset: LogOffset,
    pub records_appended: u64,
}

#[derive(Debug)]
pub enum DispatchError {
    Storage(StorageError),
    Reorder(ReorderError),
}

impl fmt::Display for DispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "{e}"),
            Self::Reorder(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for DispatchError {}

impl From<StorageError> for DispatchError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<ReorderError> for DispatchError {
    fn from(error: ReorderError) -> Self {
        Self::Reorder(error)
    }
}

#[derive(Clone)]
pub struct DispatcherConfig {
    pub lane_count: usize,
    pub lane_capacity: usize,
    pub storage_root: PathBuf,
    pub segment_config: SegmentConfig,
    pub reorder_capacity: usize,
    pub completion_capacity: usize,
    pub commit: CommitConfig,
    /// Lane append batching policy (#14). Defaults to
    /// `BatchPolicy::default()` (64 records / zero wait — a non-zero
    /// collection wait is opt-in; see `docs/BENCHMARK.md` §1a.1).
    pub lane_batch: crate::batching::BatchPolicy,
    pub metrics: Option<Arc<crate::metrics::Metrics>>,
    pub replication: Option<Arc<dyn ProduceReplicator>>,
}

pub struct ProduceWork {
    pub sequence: u64,
    pub partition: PartitionId,
    pub offset: LogOffset,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub producer: Option<(u16, u64)>,
}

pub trait ProduceReplicator: Send + Sync {
    fn replicate<'a>(
        &'a self,
        work: ProduceWork,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ReplicatedProduce, StorageError>> + Send + 'a>,
    >;
}

/// Authoritative result returned by replication. In cluster mode the
/// Raft state machine assigns both the global sequence and the
/// per-partition offset during apply; the lane's provisional values are
/// only an admission-ordering device and must not be echoed to clients.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicatedProduce {
    pub sequence: u64,
    pub offset: LogOffset,
    /// True when the replicator/state machine found this
    /// (producer_id, producer_seq) already applied and returned the
    /// original sequence without appending again.
    pub duplicate: bool,
}

impl std::fmt::Debug for DispatcherConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DispatcherConfig")
            .field("lane_count", &self.lane_count)
            .field("lane_capacity", &self.lane_capacity)
            .field("storage_root", &self.storage_root)
            .field("segment_config", &self.segment_config)
            .field("reorder_capacity", &self.reorder_capacity)
            .field("completion_capacity", &self.completion_capacity)
            .field("commit", &self.commit)
            .field("lane_batch", &self.lane_batch)
            .field("metrics", &self.metrics)
            .field("replication", &self.replication.is_some())
            .finish()
    }
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            lane_count: 4,
            lane_capacity: 256,
            storage_root: PathBuf::from("data"),
            segment_config: SegmentConfig::default(),
            reorder_capacity: 1024,
            completion_capacity: 256,
            commit: CommitConfig::default(),
            lane_batch: crate::batching::BatchPolicy::default(),
            metrics: None,
            replication: None,
        }
    }
}

impl DispatcherConfig {
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.lane_count == 0 || self.lane_capacity == 0 {
            return Err(StorageError::InvalidConfig(
                "lane_count and lane_capacity must be non-zero",
            ));
        }
        if self.reorder_capacity == 0 || self.completion_capacity == 0 {
            return Err(StorageError::InvalidConfig(
                "reorder_capacity and completion_capacity must be non-zero",
            ));
        }
        self.commit.validate()?;
        self.lane_batch.validate()?;
        self.segment_config.validate()
    }
}

pub const DEFAULT_INGRESS_CAPACITY: usize = 1024;

pub fn lane_for_key(key: &[u8], lane_count: usize) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % lane_count as u64) as usize
}

/// Shared health state for one spawned pipeline. The dispatcher sets
/// `failed` on any fatal error (lane/coordinator failure, panic, channel
/// closure); `main` supervises on it and stops admission. Never cleared.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum HealthState {
    #[default]
    Starting,
    Ready,
    Unhealthy,
    Stopped,
}

impl HealthState {
    pub fn as_u8(&self) -> u8 {
        match self {
            Self::Starting => 0,
            Self::Ready => 1,
            Self::Unhealthy => 2,
            Self::Stopped => 3,
        }
    }
}

#[derive(Debug)]
pub struct PipelineHealth {
    state: std::sync::atomic::AtomicU8,
    notify: Notify,
    health_gate: std::sync::Mutex<Option<Arc<crate::cluster::ClusterHealthGate>>>,
}

impl Default for PipelineHealth {
    fn default() -> Self {
        Self {
            state: std::sync::atomic::AtomicU8::new(HealthState::Starting.as_u8()),
            notify: Notify::new(),
            health_gate: std::sync::Mutex::new(None),
        }
    }
}

impl PipelineHealth {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn state(&self) -> HealthState {
        match self.state.load(Ordering::SeqCst) {
            1 => HealthState::Ready,
            2 => HealthState::Unhealthy,
            3 => HealthState::Stopped,
            _ => HealthState::Starting,
        }
    }
    pub fn mark_ready(&self) {
        let _ = self.state.compare_exchange(
            HealthState::Starting.as_u8(),
            HealthState::Ready.as_u8(),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }
    pub fn mark_failed(&self) {
        self.state
            .store(HealthState::Unhealthy.as_u8(), Ordering::SeqCst);
        self.notify.notify_waiters();
    }
    pub fn apply_health_gate(&self, gate: Arc<crate::cluster::ClusterHealthGate>) {
        *self.health_gate.lock().unwrap() = Some(gate);
    }

    pub fn has_health_gate(&self) -> bool {
        self.health_gate.lock().unwrap().is_some()
    }

    pub fn health_gate_ready(&self) -> bool {
        match self.health_gate.lock().unwrap().as_ref() {
            None => true,
            Some(gate) => gate.ready(),
        }
    }

    pub fn set_leader_ready(&self, ready: bool) {
        let target = if ready {
            HealthState::Ready.as_u8()
        } else {
            HealthState::Starting.as_u8()
        };
        let mut current = self.state.load(Ordering::SeqCst);
        loop {
            if current == HealthState::Unhealthy.as_u8()
                || current == HealthState::Stopped.as_u8()
                || current == target
            {
                return;
            }
            match self
                .state
                .compare_exchange(current, target, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
    pub fn mark_stopped(&self) {
        let mut current = self.state.load(Ordering::SeqCst);
        loop {
            if current == HealthState::Unhealthy.as_u8() {
                return;
            }
            match self.state.compare_exchange(
                current,
                HealthState::Stopped.as_u8(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
    pub fn is_failed(&self) -> bool {
        self.state() == HealthState::Unhealthy
    }
    pub fn is_healthy(&self) -> bool {
        !self.is_failed()
    }
    pub fn is_ready(&self) -> bool {
        self.state() == HealthState::Ready && self.health_gate_ready()
    }
    pub fn is_live(&self) -> bool {
        matches!(self.state(), HealthState::Starting | HealthState::Ready)
    }
    /// Resolves once failure has been marked. Registration happens
    /// **before** the flag check: `enable()` registers this waiter with
    /// the `Notify` first, then the flag is loaded. Either the flag is
    /// already set (return now), or it is set later â€” at which point
    /// `notify_waiters` necessarily wakes this already-registered waiter.
    /// Checking the flag before registering would race: a `mark_failed`
    /// landing between the check and the first poll would be lost
    /// (`notify_waiters` does not store a permit). All concurrent waiters
    /// resolve; calling after failure returns immediately.
    pub async fn failed(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        // Register with the Notify *before* checking the flag.
        let _ = notified.as_mut().enable();
        if self.is_failed() {
            return;
        }
        notified.await;
    }
}

/// Collect one commit batch from `completion_rx`.
///
/// Semantics (Issue #12):
/// - `first` starts the batch; a single **absolute deadline** is taken from
///   its arrival â€” later completions never extend it.
/// - `max_batch` is a hard upper bound; collection stops at it.
/// - `max_wait == 0` means: drain only what is already queued (`try_recv`).
/// - Channel closure ends collection immediately; the caller drains and
///   retires what it has, then shuts down explicitly.
/// - Returns `(events, closed)` where `closed` is true when the completion
///   channel closed during collection (or yielded nothing more while the
///   sender side is gone). Callers break their loop after retiring `events`.
pub(crate) async fn collect_commit_batch(
    config: &CommitConfig,
    first: Option<CompletionEvent>,
    rx: &mut mpsc::Receiver<CompletionEvent>,
) -> (Vec<CompletionEvent>, bool) {
    collect_commit_batch_adaptive(config, first, rx, 0).await.0
}

/// Same collector with adaptation state and collection-time reporting:
/// returns `((events, closed), collect_elapsed)`. Delegates to the shared
/// `crate::batching::collect_batch`, so lane and journal collection have
/// exactly one deadline implementation (Issue #14).
pub(crate) async fn collect_commit_batch_adaptive(
    config: &CommitConfig,
    first: Option<CompletionEvent>,
    rx: &mut mpsc::Receiver<CompletionEvent>,
    last_batch_size: usize,
) -> ((Vec<CompletionEvent>, bool), std::time::Duration) {
    let first = match first {
        Some(event) => event,
        None => match rx.recv().await {
            Some(event) => event,
            None => return ((Vec::new(), true), std::time::Duration::ZERO),
        },
    };
    let policy = config.policy();
    let (events, closed, elapsed) =
        crate::batching::collect_batch(first, rx, &policy, last_batch_size).await;
    ((events, closed), elapsed)
}

/// Wraps a whole pipeline future: on ANY error return (including early `?`
/// exits during journal/lane startup, before the tail error handling), the
/// shared health flag is marked failed and the metric counted. This is the
/// supervision invariant of Issue #12 â€” no failure path can exit silently.
async fn supervise(
    health: Arc<PipelineHealth>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
    fut: impl std::future::Future<Output = Result<Vec<LaneOutcome>, DispatchError>>,
) -> Result<Vec<LaneOutcome>, DispatchError> {
    let result = fut.await;
    if result.is_err() {
        health.mark_failed();
        if let Some(m) = &metrics {
            m.inc(&m.pipeline_failures);
        }
    } else {
        health.mark_stopped();
    }
    result
}

/// Test-only access to the batch collector (it is otherwise crate-private
/// coordinator machinery).
async fn replicate_retired(
    replication: &Arc<dyn ProduceReplicator>,
    retired: &mut [Retired],
) -> Result<(), DispatchError> {
    for one in retired.iter_mut() {
        let (key, value) = one.payload.clone().ok_or_else(|| {
            StorageError::Io(std::io::Error::other("replication payload missing"))
        })?;
        let result = replication
            .replicate(ProduceWork {
                sequence: one.sequence,
                partition: one.completion.partition,
                offset: LogOffset(one.completion.visible_end.0.saturating_sub(1)),
                key,
                value,
                producer: one.producer,
            })
            .await?;
        // The replicator/state machine is authoritative. After a failover
        // on a node that followed under a previous leader, the local lane
        // sequence can lag the applied watermark; rejecting the (correct)
        // replicated sequence here would drop the ack, burn the producer
        // sequence, and kill the coordinator. Adopt the replicated
        // sequence/offset for dedup, visibility and the client ack.
        one.sequence = result.sequence;
        one.completion.visible_end = result.offset.inc();
        one.duplicate = result.duplicate;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn collect_commit_batch_for_test(
    config: &CommitConfig,
    first: Option<CompletionEvent>,
    rx: &mut mpsc::Receiver<CompletionEvent>,
) -> (Vec<CompletionEvent>, bool) {
    collect_commit_batch(config, first, rx).await
}

fn lock_buffer(buffer: &Mutex<ReorderBuffer>) -> MutexGuard<'_, ReorderBuffer> {
    buffer
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn spawn_dispatcher(
    ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_pipeline(
        ingress_rx,
        config,
        visibility,
        None,
        Arc::new(PipelineHealth::new()),
    )
}

pub fn spawn_dispatcher_with_acks(
    ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    ack_tx: mpsc::Sender<Ack>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_pipeline(
        ingress_rx,
        config,
        visibility,
        Some(ack_tx),
        Arc::new(PipelineHealth::new()),
    )
}

/// Supervised variant: `health` is marked failed on any fatal pipeline
/// error (see `PipelineHealth`); supervisors should stop admission then.
pub fn spawn_dispatcher_supervised(
    ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    health: Arc<PipelineHealth>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_pipeline(ingress_rx, config, visibility, None, health)
}

/// v2 pipeline: ingress carries producer identity + per-request reply
/// channels. The coordinator persists the dedup mapping (synced) before
/// replying, so a retry after a crash resolves as a duplicate.
pub fn spawn_dispatcher_v2(
    ingress_rx: mpsc::Receiver<IngressMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_dispatcher_v2_supervised(
        ingress_rx,
        config,
        visibility,
        Arc::new(PipelineHealth::new()),
    )
}

/// Supervised v2 variant: `health` is marked failed on any fatal error.
pub fn spawn_dispatcher_v2_supervised(
    ingress_rx: mpsc::Receiver<IngressMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    health: Arc<PipelineHealth>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    config
        .validate()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let supervise_health = health.clone();
    let supervise_metrics = config.metrics.clone();
    Ok(tokio::spawn(supervise(
        supervise_health,
        supervise_metrics,
        async move {
            use crate::netproto::{DedupStore, DedupVerdict};
            let recover_t0 = tokio::time::Instant::now();
            let mut journal = CommitJournal::open(&config.storage_root).await?;
            if let Some(m) = &config.metrics {
                m.stage_observe(
                    &m.journal_recovery_ns,
                    &m.journal_recovery_samples,
                    recover_t0.elapsed(),
                );
            }
            let mut dedup_store = DedupStore::open(&config.storage_root).await?;
            // Issue #15: unified journal is authoritative for mappings it
            // carries (v2 entries); legacy dedup file state loaded above is
            // kept for pre-#15 data. Disagreement = corruption, fail-stop.
            dedup_store.seed_from_journal(&journal.dedup_mappings)?;
            let dedup = Arc::new(tokio::sync::Mutex::new(dedup_store));
            tracing::info!(
                entries = journal.entry_count(),
                torn_tail_bytes = journal.recovery().torn_tail_truncated_bytes,
                v1_entries = journal.recovery().v1_entries,
                v2_entries = journal.recovery().v2_entries,
                dedup_rebuilt = journal.recovery().dedup_mappings_rebuilt,
                watermark = ?journal.watermark(),
                "commit journal recovered"
            );
            visibility.seed_from_journal(&journal);
            crate::storage::load_or_init_partition_count(&config.storage_root, config.lane_count)
                .await?;
            let start_sequence = match journal.watermark() {
                None => 0,
                Some(watermark) => watermark
                    .checked_add(1)
                    .ok_or(StorageError::SequenceExhausted)?,
            };
            let buffer = Arc::new(Mutex::new(ReorderBuffer::new(
                config.reorder_capacity,
                start_sequence,
            )?));
            let retire_notify = Arc::new(Notify::new());
            let (completion_tx, mut completion_rx) =
                mpsc::channel::<CompletionEvent>(config.completion_capacity);
            let mut lane_txs = Vec::with_capacity(config.lane_count);
            let mut lane_handles = Vec::with_capacity(config.lane_count);
            for lane in 0..config.lane_count {
                let partition = PartitionId(lane as u32);
                let mut log =
                    SegmentedLog::open(&config.storage_root, partition, config.segment_config)
                        .await?;
                log.truncate_to(journal.visible_end(partition)).await?;
                let start_offset = log.end_offset();
                let (tx, rx) = mpsc::channel::<SequencedMessage>(config.lane_capacity);
                lane_txs.push(tx);
                let lane_completion_tx = completion_tx.clone();
                let lane_handle: JoinHandle<Result<LaneOutcome, StorageError>> =
                    tokio::spawn(run_lane(
                        log,
                        partition,
                        start_offset,
                        rx,
                        lane_completion_tx,
                        config.metrics.clone(),
                        config.lane_batch,
                        config.replication.is_some(),
                    ));
                lane_handles.push(lane_handle);
            }
            drop(completion_tx);
            let coordinator_buffer = buffer.clone();
            let coordinator_notify = retire_notify.clone();
            let coordinator_visibility = visibility.clone();
            let coordinator_metrics = config.metrics.clone();
            let coordinator_dedup = dedup.clone();
            let coordinator_replication = config.replication.clone();
            let commit_config = config.commit;
            let coordinator_handle = tokio::spawn(async move {
                let mut retired_total: u64 = 0;
                let mut last_journal_batch: usize = 0;
                while let Some(first) = completion_rx.recv().await {
                    // Collection time only (excludes journal/dedup syncs and
                    // reorder work below) — #14 metric split. One sample per
                    // batch, only when metrics attached.
                    let ((events, _closed), collect_elapsed) = collect_commit_batch_adaptive(
                        &commit_config,
                        Some(first),
                        &mut completion_rx,
                        last_journal_batch,
                    )
                    .await;
                    last_journal_batch = events.len();
                    if let Some(m) = &coordinator_metrics {
                        m.stage_observe(
                            &m.completion_channel_wait_ns,
                            &m.completion_channel_wait_samples,
                            collect_elapsed,
                        );
                    }
                    for event in events {
                        lock_buffer(&coordinator_buffer).complete(event)?;
                    }
                    let mut retired_now = Vec::new();
                    loop {
                        let next = {
                            let mut guard = lock_buffer(&coordinator_buffer);
                            guard.retire_next()
                        };
                        let Some(one) = next else { break };
                        retired_now.push(one);
                    }
                    if !retired_now.is_empty() {
                        if let Some(replication) = &coordinator_replication {
                            replicate_retired(replication, &mut retired_now).await?;
                        } else {
                            // 1) durable commit of the records themselves
                            let entries: Vec<_> =
                                retired_now.iter().map(JournalEntry::from).collect();
                            let jt0 = coordinator_metrics
                                .as_ref()
                                .map(|_| tokio::time::Instant::now());
                            let (write_ns, sync_ns) = journal.append_batch_timed(&entries).await?;
                            if let Some(m) = &coordinator_metrics {
                                let _ = jt0;
                                m.stage_observe(
                                    &m.journal_append_ns,
                                    &m.journal_append_samples,
                                    write_ns,
                                );
                                m.stage_observe(
                                    &m.journal_sync_ns,
                                    &m.journal_sync_samples,
                                    sync_ns,
                                );
                                m.observe_journal_batch(retired_now.len());
                            }
                        }
                        // 2) Issue #15: dedup mappings are IN the journal
                        // entries above — the single journal sync already
                        // made them durable. Mirror into DedupStore memory
                        // only (no second sync on the ack critical path).
                        {
                            let mut guard = coordinator_dedup.lock().await;
                            for one in &retired_now {
                                if let Some((pid, pseq)) = one.producer {
                                    guard.record_in_memory(pid, pseq, one.sequence);
                                }
                            }
                        }
                        if let Some(metrics) = &coordinator_metrics {
                            metrics.inc(&metrics.journal_batches);
                            for _ in &retired_now {
                                metrics.inc(&metrics.records_retired);
                            }
                        }
                        for one in &retired_now {
                            coordinator_visibility.advance_sequence(
                                one.completion.partition,
                                one.completion.visible_end,
                                one.sequence,
                            );
                        }
                        let retired_count = retired_now.len() as u64;
                        for one in retired_now {
                            if let Some(resp) = one.resp {
                                let _ = resp.send(IngressAck {
                                    global_sequence: one.sequence,
                                    status: u8::from(one.duplicate),
                                });
                            }
                        }
                        retired_total += retired_count;
                    }
                    if let Some(m) = &coordinator_metrics {
                        m.reorder_outstanding.store(
                            lock_buffer(&coordinator_buffer).outstanding() as u64,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                    }
                    coordinator_notify.notify_waiters();
                }
                loop {
                    let next = {
                        let mut guard = lock_buffer(&coordinator_buffer);
                        guard.retire_next()
                    };
                    let Some(mut one) = next else { break };
                    if let Some(replication) = &coordinator_replication {
                        replicate_retired(replication, std::slice::from_mut(&mut one)).await?;
                    } else {
                        let entry = JournalEntry::from(&one);
                        journal.append_batch(std::slice::from_ref(&entry)).await?;
                    }
                    if let Some((pid, pseq)) = one.producer {
                        coordinator_dedup
                            .lock()
                            .await
                            .record_in_memory(pid, pseq, one.sequence);
                    }
                    if let Some(metrics) = &coordinator_metrics {
                        metrics.inc(&metrics.journal_batches);
                        metrics.inc(&metrics.records_retired);
                    }
                    coordinator_visibility.advance_sequence(
                        one.completion.partition,
                        one.completion.visible_end,
                        one.sequence,
                    );
                    if let Some(resp) = one.resp {
                        let _ = resp.send(IngressAck {
                            global_sequence: one.sequence,
                            status: u8::from(one.duplicate),
                        });
                    }
                    retired_total += 1;
                }
                lock_buffer(&coordinator_buffer).finish()?;
                Ok::<u64, DispatchError>(retired_total)
            });
            if lane_handles.iter().any(|h| h.is_finished()) || coordinator_handle.is_finished() {
                return Err(StorageError::Io(std::io::Error::other(
                    "pipeline task failed during startup",
                ))
                .into());
            }
            if health.health_gate_ready() {
                health.mark_ready();
            }
            let mut first_error: Option<DispatchError> = None;
            let mut sequence = start_sequence;
            let mut ingress_rx = ingress_rx;
            'ingress: while let Some(message) = ingress_rx.recv().await {
                if let Some(m) = &config.metrics {
                    m.ingress_depth.store(
                        ingress_rx.len() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
                // Dedup check happens in the single ingress task (no race).
                if let Some((pid, pseq)) = message.producer {
                    let mut dedup_guard = dedup.lock().await;
                    let verdict = dedup_guard.check(pid, pseq);
                    drop(dedup_guard);
                    match verdict {
                        DedupVerdict::Duplicate { global_sequence } => {
                            if let Some(resp) = message.resp {
                                let _ = resp.send(IngressAck {
                                    global_sequence,
                                    status: 1,
                                });
                            }
                            if let Some(m) = &config.metrics {
                                m.inc(&m.duplicate_produces);
                            }
                            continue;
                        }
                        DedupVerdict::OutOfOrder { .. } if config.replication.is_none() => {
                            if let Some(resp) = message.resp {
                                let _ = resp.send(IngressAck {
                                    global_sequence: u64::MAX,
                                    status: 2,
                                });
                            }
                            if let Some(m) = &config.metrics {
                                m.inc(&m.out_of_order_produces);
                            }
                            continue;
                        }
                        DedupVerdict::Accept | DedupVerdict::OutOfOrder { .. } => {}
                    }
                }
                let lane = lane_for_key(&message.key, lane_txs.len());
                let current = sequence;
                let generation = loop {
                    let notified = retire_notify.notified();
                    tokio::pin!(notified);
                    let admission = lock_buffer(&buffer).try_admit(current);
                    match admission {
                        Ok(admission) => break admission.generation,
                        Err(ReorderError::WindowFull { .. }) => {
                            if let Some(m) = &config.metrics {
                                m.inc(&m.window_full_total);
                            }
                            notified.await;
                        }
                        Err(e) => {
                            first_error = Some(e.into());
                            break 'ingress;
                        }
                    }
                };
                if let Some(metrics) = &config.metrics {
                    metrics.inc(&metrics.records_admitted);
                }
                if let Some(next) = current.checked_add(1) {
                    sequence = next;
                }
                if lane_txs[lane]
                    .send(SequencedMessage {
                        sequence: current,
                        generation,
                        key: message.key,
                        value: message.value,
                        producer: message.producer,
                        resp: message.resp,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            drop(lane_txs);
            let mut outcomes = Vec::with_capacity(lane_handles.len());
            for handle in lane_handles {
                match handle.await {
                    Ok(Ok(outcome)) => outcomes.push(outcome),
                    Ok(Err(e)) => {
                        if first_error.is_none() {
                            first_error = Some(e.into());
                        }
                    }
                    Err(e) => {
                        if first_error.is_none() {
                            first_error =
                                Some(StorageError::Io(io::Error::other(e.to_string())).into());
                        }
                    }
                }
            }
            match coordinator_handle.await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    if first_error.is_none() {
                        first_error =
                            Some(StorageError::Io(io::Error::other(e.to_string())).into());
                    }
                }
            }
            match first_error {
                Some(e) => Err(e),
                None => Ok(outcomes),
            }
        },
    )))
}

fn spawn_pipeline(
    mut ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    ack_tx: Option<mpsc::Sender<Ack>>,
    health: Arc<PipelineHealth>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    config
        .validate()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let supervise_health = health.clone();
    let supervise_metrics = config.metrics.clone();
    Ok(tokio::spawn(supervise(
        supervise_health,
        supervise_metrics,
        async move {
            let mut journal = CommitJournal::open(&config.storage_root).await?;
            tracing::info!(
                entries = journal.entry_count(),
                torn_tail_bytes = journal.recovery().torn_tail_truncated_bytes,
                watermark = ?journal.watermark(),
                "commit journal recovered"
            );
            visibility.seed_from_journal(&journal);
            crate::storage::load_or_init_partition_count(&config.storage_root, config.lane_count)
                .await?;
            let start_sequence = match journal.watermark() {
                None => 0,
                Some(watermark) => watermark
                    .checked_add(1)
                    .ok_or(StorageError::SequenceExhausted)?,
            };
            let buffer = Arc::new(Mutex::new(ReorderBuffer::new(
                config.reorder_capacity,
                start_sequence,
            )?));
            let retire_notify = Arc::new(Notify::new());
            let (completion_tx, mut completion_rx) =
                mpsc::channel::<CompletionEvent>(config.completion_capacity);
            let mut lane_txs = Vec::with_capacity(config.lane_count);
            let mut lane_handles = Vec::with_capacity(config.lane_count);
            for lane in 0..config.lane_count {
                let partition = PartitionId(lane as u32);
                let mut log =
                    SegmentedLog::open(&config.storage_root, partition, config.segment_config)
                        .await?;
                log.truncate_to(journal.visible_end(partition)).await?;
                let start_offset = log.end_offset();
                let (tx, rx) = mpsc::channel::<SequencedMessage>(config.lane_capacity);
                lane_txs.push(tx);
                let lane_completion_tx = completion_tx.clone();
                let lane_handle: JoinHandle<Result<LaneOutcome, StorageError>> =
                    tokio::spawn(run_lane(
                        log,
                        partition,
                        start_offset,
                        rx,
                        lane_completion_tx,
                        config.metrics.clone(),
                        config.lane_batch,
                        config.replication.is_some(),
                    ));
                lane_handles.push(lane_handle);
            }
            drop(completion_tx);
            let coordinator_buffer = buffer.clone();
            let coordinator_notify = retire_notify.clone();
            let coordinator_visibility = visibility.clone();
            let coordinator_metrics = config.metrics.clone();
            let coordinator_replication = config.replication.clone();
            let commit_config = config.commit;
            let coordinator_handle = tokio::spawn(async move {
                let mut retired_total: u64 = 0;
                let mut last_journal_batch: usize = 0;
                while let Some(first) = completion_rx.recv().await {
                    // Collection time only (excludes journal/dedup syncs and
                    // reorder work below) — #14 metric split. One sample per
                    // batch, only when metrics attached.
                    let ((events, _closed), collect_elapsed) = collect_commit_batch_adaptive(
                        &commit_config,
                        Some(first),
                        &mut completion_rx,
                        last_journal_batch,
                    )
                    .await;
                    last_journal_batch = events.len();
                    if let Some(m) = &coordinator_metrics {
                        m.stage_observe(
                            &m.completion_channel_wait_ns,
                            &m.completion_channel_wait_samples,
                            collect_elapsed,
                        );
                    }
                    for event in events {
                        let mut guard = lock_buffer(&coordinator_buffer);
                        guard.complete(event)?;
                    }
                    let mut retired_now = Vec::new();
                    loop {
                        let next = {
                            let mut guard = lock_buffer(&coordinator_buffer);
                            guard.retire_next()
                        };
                        let Some(one) = next else { break };
                        retired_now.push(one);
                    }
                    if !retired_now.is_empty() {
                        if let Some(replication) = &coordinator_replication {
                            replicate_retired(replication, &mut retired_now).await?;
                        } else {
                            let entries: Vec<_> =
                                retired_now.iter().map(JournalEntry::from).collect();
                            let jt0 = coordinator_metrics
                                .as_ref()
                                .map(|_| tokio::time::Instant::now());
                            let (write_ns, sync_ns) = journal.append_batch_timed(&entries).await?;
                            if let Some(m) = &coordinator_metrics {
                                let _ = jt0;
                                m.stage_observe(
                                    &m.journal_append_ns,
                                    &m.journal_append_samples,
                                    write_ns,
                                );
                                m.stage_observe(
                                    &m.journal_sync_ns,
                                    &m.journal_sync_samples,
                                    sync_ns,
                                );
                                m.observe_journal_batch(retired_now.len());
                            }
                        }
                        if let Some(metrics) = &coordinator_metrics {
                            metrics.inc(&metrics.journal_batches);
                            for _ in &retired_now {
                                metrics.inc(&metrics.records_retired);
                            }
                        }
                        for one in &retired_now {
                            coordinator_visibility.advance_sequence(
                                one.completion.partition,
                                one.completion.visible_end,
                                one.sequence,
                            );
                        }
                        if let Some(ack_sink) = &ack_tx {
                            for one in &retired_now {
                                ack_sink
                                    .send(Ack {
                                        sequence: one.sequence,
                                    })
                                    .await
                                    .map_err(|_| {
                                        StorageError::Io(io::Error::other("ack channel closed"))
                                    })?;
                            }
                        }
                        retired_total += retired_now.len() as u64;
                    }
                    coordinator_notify.notify_waiters();
                }
                loop {
                    let next = {
                        let mut guard = lock_buffer(&coordinator_buffer);
                        guard.retire_next()
                    };
                    let Some(mut one) = next else { break };
                    if let Some(replication) = &coordinator_replication {
                        replicate_retired(replication, std::slice::from_mut(&mut one)).await?;
                    } else {
                        let entry = JournalEntry::from(&one);
                        journal.append_batch(std::slice::from_ref(&entry)).await?;
                    }
                    if let Some(metrics) = &coordinator_metrics {
                        metrics.inc(&metrics.journal_batches);
                        metrics.inc(&metrics.records_retired);
                    }
                    coordinator_visibility.advance_sequence(
                        one.completion.partition,
                        one.completion.visible_end,
                        one.sequence,
                    );
                    if let Some(ack_sink) = &ack_tx {
                        ack_sink
                            .send(Ack {
                                sequence: one.sequence,
                            })
                            .await
                            .map_err(|_| {
                                StorageError::Io(io::Error::other("ack channel closed"))
                            })?;
                    }
                    retired_total += 1;
                }
                lock_buffer(&coordinator_buffer).finish()?;
                Ok::<u64, DispatchError>(retired_total)
            });
            if lane_handles.iter().any(|h| h.is_finished()) || coordinator_handle.is_finished() {
                return Err(StorageError::Io(std::io::Error::other(
                    "pipeline task failed during startup",
                ))
                .into());
            }
            health.mark_ready();
            let mut first_error: Option<DispatchError> = None;
            let mut sequence = start_sequence;
            'ingress: while let Some(message) = ingress_rx.recv().await {
                let lane = lane_for_key(&message.key, lane_txs.len());
                let current = sequence;
                let generation = loop {
                    let notified = retire_notify.notified();
                    tokio::pin!(notified);
                    let admission = lock_buffer(&buffer).try_admit(current);
                    match admission {
                        Ok(admission) => break admission.generation,
                        Err(ReorderError::WindowFull { .. }) => {
                            notified.await;
                        }
                        Err(e) => {
                            first_error = Some(e.into());
                            break 'ingress;
                        }
                    }
                };
                if let Some(metrics) = &config.metrics {
                    metrics.inc(&metrics.records_admitted);
                }
                if let Some(next) = current.checked_add(1) {
                    sequence = next;
                }
                let sequenced = SequencedMessage {
                    sequence: current,
                    generation,
                    key: message.key,
                    value: message.value,
                    producer: None,
                    resp: None,
                };
                if lane_txs[lane].send(sequenced).await.is_err() {
                    break;
                }
            }
            drop(lane_txs);
            let mut outcomes = Vec::with_capacity(lane_handles.len());
            for handle in lane_handles {
                match handle.await {
                    Ok(Ok(outcome)) => outcomes.push(outcome),
                    Ok(Err(e)) => {
                        if first_error.is_none() {
                            first_error = Some(e.into());
                        }
                    }
                    Err(e) => {
                        if first_error.is_none() {
                            first_error =
                                Some(StorageError::Io(io::Error::other(e.to_string())).into());
                        }
                    }
                }
            }
            match coordinator_handle.await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    if first_error.is_none() {
                        first_error =
                            Some(StorageError::Io(io::Error::other(e.to_string())).into());
                    }
                }
            }
            match first_error {
                Some(e) => Err(e),
                None => Ok(outcomes),
            }
        },
    )))
}
