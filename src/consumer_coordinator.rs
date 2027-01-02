use crate::consumer::{
    load_committed, load_committed_if_present, persist_committed, GroupId, VisibilityBoundary,
};
use crate::metrics::Metrics;
use crate::storage::{
    crc32, LogOffset, LogReader, PartitionId, SegmentConfig, StorageError, StoredRecord,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

pub const CONSUMER_JOURNAL_FILE: &str = "consumer-state.journal";
pub const DEAD_LETTER_FILE: &str = "dead-letter.journal";
const JOURNAL_VERSION: u8 = 1;
const DLQ_VERSION: u8 = 2;
const KIND_JOIN: u8 = 1;
const KIND_DELIVER: u8 = 2;
const KIND_ACK: u8 = 3;
const KIND_NACK: u8 = 4;
const KIND_DEAD: u8 = 5;
const KIND_LEGACY_COMMIT: u8 = 6;
const KIND_SNAPSHOT: u8 = 10;
const KIND_META: u8 = 11;
const KIND_GROUP_JOIN: u8 = 12;
const KIND_GROUP_LEAVE: u8 = 13;
/// Session release (disconnect / rejoin fence). Durable in cluster
/// mode: appended+replicated before the local inactive transition,
/// so a follower replaying the journal fences the session too.
const KIND_RELEASE: u8 = 14;
const KIND_GROUP_JOIN_V2: u8 = 15;
const MAX_REASON_BYTES: usize = 255;

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            Err(_) => 0,
        }
    }
}

#[derive(Clone)]
pub struct ManualClock {
    value: Arc<AtomicU64>,
}

impl ManualClock {
    pub fn new(value: u64) -> Self {
        Self {
            value: Arc::new(AtomicU64::new(value)),
        }
    }

    pub fn advance(&self, millis: u64) {
        self.value.fetch_add(millis, Ordering::SeqCst);
    }

    pub fn set(&self, value: u64) {
        self.value.store(value, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.value.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConsumerConfig {
    pub ack_timeout_ms: u64,
    pub max_attempts: u32,
    pub initial_retry_delay_ms: u64,
    pub max_retry_delay_ms: u64,
    pub max_in_flight: usize,
    pub journal_compact_bytes: u64,
    pub member_lease_ms: u64,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            ack_timeout_ms: 30_000,
            max_attempts: 5,
            initial_retry_delay_ms: 200,
            max_retry_delay_ms: 30_000,
            max_in_flight: 256,
            journal_compact_bytes: 1 << 20,
            member_lease_ms: 10_000,
        }
    }
}

impl ConsumerConfig {
    pub fn validate(&self) -> Result<(), CoordinatorError> {
        if self.ack_timeout_ms == 0 {
            return Err(CoordinatorError::InvalidConfig(
                "ack_timeout_ms must be non-zero",
            ));
        }
        if self.max_attempts == 0 {
            return Err(CoordinatorError::InvalidConfig(
                "max_attempts must be non-zero",
            ));
        }
        if self.max_retry_delay_ms < self.initial_retry_delay_ms {
            return Err(CoordinatorError::InvalidConfig(
                "max_retry_delay_ms must be >= initial_retry_delay_ms",
            ));
        }
        if self.max_in_flight == 0 {
            return Err(CoordinatorError::InvalidConfig(
                "max_in_flight must be non-zero",
            ));
        }
        if self.member_lease_ms == 0 {
            return Err(CoordinatorError::InvalidConfig(
                "member_lease_ms must be non-zero",
            ));
        }
        if self.journal_compact_bytes == 0 {
            return Err(CoordinatorError::InvalidConfig(
                "journal_compact_bytes must be non-zero",
            ));
        }
        Ok(())
    }
}

pub fn retry_delay_ms(
    config: &ConsumerConfig,
    attempt_failed: u32,
    delivery_id: u64,
    offset: u64,
) -> u64 {
    if config.initial_retry_delay_ms == 0 {
        return 0;
    }
    let shift = attempt_failed.saturating_sub(1).min(20);
    let base = config
        .initial_retry_delay_ms
        .saturating_mul(1u64 << shift)
        .min(config.max_retry_delay_ms);
    let span = base / 4 + 1;
    let hashed = delivery_id.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ offset.wrapping_mul(0xC2B2_AE3D_27D4_EB4F)
        ^ (attempt_failed as u64).wrapping_mul(0x1656_67B1_9E37_79F9);
    base.saturating_add((hashed >> 16) % span)
        .min(config.max_retry_delay_ms)
}

#[derive(Debug)]
pub enum CoordinatorError {
    Storage(StorageError),
    InvalidConfig(&'static str),
    StaleSession,
    InvalidDelivery,
    DuplicateDelivery,
    OffsetRegression {
        committed: LogOffset,
        attempted: LogOffset,
    },
    BeyondVisible {
        attempted: LogOffset,
        visible: LogOffset,
    },
    DlqWriteFailed,
    ReliableManagedGroup,
    OffsetExpired {
        offset: LogOffset,
        start: LogOffset,
        end: LogOffset,
    },
}

impl fmt::Display for CoordinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "{e}"),
            Self::InvalidConfig(reason) => write!(f, "invalid consumer config: {reason}"),
            Self::StaleSession => write!(f, "stale consumer session"),
            Self::InvalidDelivery => write!(f, "invalid delivery"),
            Self::DuplicateDelivery => write!(f, "duplicate delivery acknowledgement"),
            Self::OffsetRegression {
                committed,
                attempted,
            } => write!(f, "offset regression from {committed} to {attempted}"),
            Self::BeyondVisible { attempted, visible } => {
                write!(f, "offset {attempted} beyond visible end {visible}")
            }
            Self::DlqWriteFailed => write!(f, "dead-letter write failed"),
            Self::ReliableManagedGroup => {
                write!(f, "consumer group is managed by reliable delivery")
            }
            Self::OffsetExpired { offset, start, end } => write!(
                f,
                "offset {offset} expired by retention, retained start is {start}, log end is {end}"
            ),
        }
    }
}

impl std::error::Error for CoordinatorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(e) => Some(e),
            _ => None,
        }
    }
}

impl From<StorageError> for CoordinatorError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<io::Error> for CoordinatorError {
    fn from(error: io::Error) -> Self {
        Self::Storage(StorageError::Io(error))
    }
}

#[derive(Clone, Debug)]
pub struct DeliveredRecord {
    pub delivery_id: u64,
    pub offset: LogOffset,
    pub producer_sequence: u64,
    pub attempt: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinOutcome {
    pub generation: u64,
    pub committed: LogOffset,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AckOutcome {
    pub committed: LogOffset,
    pub dead_lettered: bool,
}

#[derive(Clone, Debug)]
pub struct GroupStatus {
    pub committed: LogOffset,
    pub generation: u64,
    pub session_active: bool,
    pub next_offset: LogOffset,
    pub pending: usize,
    pub in_flight: usize,
    pub resolved_ahead: usize,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MemberId(String);

impl MemberId {
    pub fn new(value: &str) -> Result<Self, CoordinatorError> {
        if value.is_empty() || value.len() > 64 || value == "." || value == ".." {
            return Err(CoordinatorError::InvalidConfig("invalid member id"));
        }
        if !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(CoordinatorError::InvalidConfig("invalid member id"));
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug)]
pub struct GroupJoinOutcome {
    pub epoch: u64,
    pub owned: Vec<(PartitionId, u64)>,
}

#[derive(Clone, Debug)]
pub struct MemberInfo {
    pub member_id: MemberId,
    pub owned: Vec<PartitionId>,
    pub last_heartbeat_ms: u64,
    pub epoch: u64,
}

#[derive(Clone, Debug)]
pub struct GroupPin {
    pub group: GroupId,
    pub committed: LogOffset,
    pub session_active: bool,
    pub generation: u64,
    pub last_activity_ms: u64,
}

#[derive(Clone, Debug)]
pub struct DeadLetterEntry {
    pub group: GroupId,
    pub partition: PartitionId,
    pub offset: LogOffset,
    pub producer_sequence: u64,
    pub attempt: u32,
    pub timestamp_ms: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub reason: String,
}

#[derive(Clone, Copy, Debug)]
enum PendingState {
    InFlight { deadline_ms: u64 },
    Retry { not_before_ms: u64 },
}

impl PendingState {
    fn due(self, now_ms: u64) -> bool {
        match self {
            Self::InFlight { deadline_ms } => deadline_ms <= now_ms,
            Self::Retry { not_before_ms } => not_before_ms <= now_ms,
        }
    }

    fn is_in_flight(self) -> bool {
        matches!(self, Self::InFlight { .. })
    }
}

#[derive(Clone, Copy, Debug)]
struct Pending {
    delivery_id: u64,
    attempt: u32,
    state: PendingState,
}

#[derive(Debug)]
struct GroupState {
    committed: LogOffset,
    generation: u64,
    session_active: bool,
    next_offset: LogOffset,
    pending: BTreeMap<u64, Pending>,
    resolved: BTreeSet<u64>,
    last_activity_ms: u64,
    owner: Option<String>,
}

#[derive(Clone, Debug)]
struct MemberState {
    last_heartbeat_ms: u64,
    owned: BTreeSet<PartitionId>,
}

#[derive(Clone, Debug, Default)]
struct GroupMembership {
    epoch: u64,
    members: BTreeMap<String, MemberState>,
    partitions: BTreeSet<PartitionId>,
}

impl Default for GroupState {
    fn default() -> Self {
        Self {
            committed: LogOffset::ZERO,
            generation: 0,
            session_active: false,
            next_offset: LogOffset::ZERO,
            pending: BTreeMap::new(),
            resolved: BTreeSet::new(),
            last_activity_ms: 0,
            owner: None,
        }
    }
}

impl GroupState {
    fn advance_committed(&mut self) -> u64 {
        let mut delta = 0u64;
        while self.resolved.remove(&self.committed.0) {
            self.committed = self.committed.inc();
            delta += 1;
        }
        delta
    }

    fn prune_below_committed(&mut self) {
        let committed = self.committed.0;
        self.pending.retain(|offset, _| *offset >= committed);
        self.resolved.retain(|offset| *offset >= committed);
        if self.next_offset.0 < committed {
            self.next_offset = self.committed;
        }
    }

    fn in_flight_count(&self) -> usize {
        self.pending
            .values()
            .filter(|pending| pending.state.is_in_flight())
            .count()
    }
}

struct Inner {
    file: Option<File>,
    path: PathBuf,
    bytes_len: u64,
    groups: HashMap<(GroupId, PartitionId), GroupState>,
    memberships: HashMap<GroupId, GroupMembership>,
    next_delivery_id: u64,
    ack_timeout_ms: u64,
    broken: bool,
    journal_fail: bool,
    hook: Option<Arc<dyn ReplicationHook>>,
}

#[derive(Clone, Debug)]
pub enum ReplicatedFrame {
    Consumer(Vec<u8>),
    Dlq(Vec<u8>),
}

pub trait ReplicationHook: Send + Sync {
    fn replicate<'a>(
        &'a self,
        frame: ReplicatedFrame,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), CoordinatorError>> + Send + 'a>,
    >;
}

pub struct ConsumerCoordinator {
    root: PathBuf,
    segment_config: SegmentConfig,
    visibility: Arc<dyn VisibilityBoundary>,
    config: ConsumerConfig,
    clock: Arc<dyn Clock>,
    metrics: Option<Arc<Metrics>>,
    inner: Mutex<Inner>,
    dlq: Arc<Mutex<DlqStore>>,
}

struct DlqStore {
    file: Option<File>,
    entries: Vec<DeadLetterEntry>,
    keys: HashSet<(String, u32, u64)>,
    fail_writes: bool,
    bytes_len: u64,
    broken: bool,
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn encode_frame_version(version: u8, kind: u8, payload: &[u8]) -> Vec<u8> {
    let after_len = 1 + 4 + 1 + payload.len();
    let mut crc_data = Vec::with_capacity(1 + 1 + payload.len());
    crc_data.push(version);
    crc_data.push(kind);
    crc_data.extend_from_slice(payload);
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(4 + after_len);
    out.extend_from_slice(&(after_len as u32).to_be_bytes());
    out.push(version);
    out.extend_from_slice(&crc.to_be_bytes());
    out.push(kind);
    out.extend_from_slice(payload);
    out
}

fn encode_frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    encode_frame_version(JOURNAL_VERSION, kind, payload)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
    path: PathBuf,
    base: u64,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8], path: PathBuf, base: u64) -> Self {
        Self {
            bytes,
            pos: 0,
            path,
            base,
        }
    }

    fn corrupt(&self, reason: &'static str) -> CoordinatorError {
        CoordinatorError::Storage(StorageError::Corruption {
            path: self.path.clone(),
            byte_offset: self.base + self.pos as u64,
            reason,
        })
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], CoordinatorError> {
        if self.pos + count > self.bytes.len() {
            return Err(self.corrupt("consumer journal entry truncated"));
        }
        let start = self.pos;
        self.pos += count;
        Ok(&self.bytes[start..start + count])
    }

    fn u8(&mut self) -> Result<u8, CoordinatorError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CoordinatorError> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, CoordinatorError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, CoordinatorError> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn group(&mut self) -> Result<GroupId, CoordinatorError> {
        let len = self.u16()? as usize;
        let bytes = self.take(len)?;
        let text = std::str::from_utf8(bytes).map_err(|_| self.corrupt("invalid group id"))?;
        GroupId::new(text).map_err(|_| self.corrupt("invalid group id"))
    }

    fn finish(&self) -> Result<(), CoordinatorError> {
        if self.pos != self.bytes.len() {
            return Err(self.corrupt("consumer journal entry has trailing bytes"));
        }
        Ok(())
    }
}

fn group_payload(
    out: &mut Vec<u8>,
    partition: PartitionId,
    generation: u64,
    delivery_id: u64,
    offset: LogOffset,
    group: &GroupId,
) {
    put_u32(out, partition.0);
    put_u64(out, generation);
    put_u64(out, delivery_id);
    put_u64(out, offset.0);
    put_u16(out, group.as_str().len() as u16);
    out.extend_from_slice(group.as_str().as_bytes());
}

fn truncate_reason(reason: &str) -> String {
    if reason.len() <= MAX_REASON_BYTES {
        return reason.to_string();
    }
    let mut end = MAX_REASON_BYTES;
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason[..end].to_string()
}

async fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    #[cfg(unix)]
    {
        tokio::fs::File::open(dir).await?.sync_all().await?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

impl DlqStore {
    async fn open(root: &Path) -> Result<Self, CoordinatorError> {
        tokio::fs::create_dir_all(root).await?;
        let path = root.join(DEAD_LETTER_FILE);
        let mut store = Self {
            file: None,
            entries: Vec::new(),
            keys: HashSet::new(),
            fail_writes: false,
            bytes_len: 0,
            broken: false,
        };
        if !path.exists() {
            let created = File::create(&path).await?;
            created.sync_all().await?;
            drop(created);
            sync_dir(root).await?;
            store.file = Some(
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await?,
            );
            return Ok(store);
        }
        let bytes = tokio::fs::read(&path).await?;
        let file_len = bytes.len() as u64;
        let mut pos = 0usize;
        let mut torn: Option<usize> = None;
        while pos < bytes.len() {
            if bytes.len() - pos < 4 {
                torn = Some(pos);
                break;
            }
            let entry_len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            let total = 4usize.checked_add(entry_len);
            let total = match total {
                Some(value) => value,
                None => {
                    torn = Some(pos);
                    break;
                }
            };
            if entry_len < 6 {
                if pos + total >= bytes.len() {
                    torn = Some(pos);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: pos as u64,
                    reason: "dead-letter journal corrupt",
                }
                .into());
            }
            if pos + total > bytes.len() {
                torn = Some(pos);
                break;
            }
            let is_final = pos + total >= bytes.len();
            let version = bytes[pos + 4];
            let stored_crc = u32::from_be_bytes(bytes[pos + 5..pos + 9].try_into().unwrap());
            let mut crc_data = Vec::with_capacity(entry_len - 4);
            crc_data.push(version);
            crc_data.push(bytes[pos + 9]);
            crc_data.extend_from_slice(&bytes[pos + 10..pos + total]);
            if (version != JOURNAL_VERSION && version != DLQ_VERSION)
                || crc32(&crc_data) != stored_crc
            {
                if is_final {
                    torn = Some(pos);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: pos as u64,
                    reason: "dead-letter journal corrupt",
                }
                .into());
            }
            let mut cursor = Cursor::new(
                &bytes[pos + 10..pos + total],
                path.clone(),
                (pos + 10) as u64,
            );
            let entry = parse_dlq_payload(&mut cursor, version)?;
            store.keys.insert((
                entry.group.as_str().to_string(),
                entry.partition.0,
                entry.offset.0,
            ));
            store.entries.push(entry);
            pos += total;
        }
        if let Some(valid_end) = torn {
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?;
            file.set_len(valid_end as u64).await?;
            file.sync_all().await?;
            store.bytes_len = valid_end as u64;
        } else {
            store.bytes_len = file_len;
        }
        store.file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .await?,
        );
        Ok(store)
    }

    async fn append(&mut self, entry: &DeadLetterEntry) -> Result<bool, StorageError> {
        let key = (
            entry.group.as_str().to_string(),
            entry.partition.0,
            entry.offset.0,
        );
        if self.keys.contains(&key) {
            return Ok(false);
        }
        if self.fail_writes {
            return Err(StorageError::Io(io::Error::other(
                "injected dead-letter write failure",
            )));
        }
        if self.broken {
            return Err(StorageError::Io(io::Error::other(
                "dead-letter journal requires recovery",
            )));
        }
        let bytes = encode_frame_version(DLQ_VERSION, 1, &encode_dlq_payload(entry));
        let start_len = self.bytes_len;
        let append_result = {
            let file = self.file.as_mut().expect("dlq file open");
            match file.write_all(&bytes).await {
                Ok(()) => file.sync_all().await,
                Err(error) => Err(error),
            }
        };
        if let Err(error) = append_result {
            let repair = match self.file.as_mut() {
                Some(file) => match file.set_len(start_len).await {
                    Ok(()) => file.sync_all().await,
                    Err(repair_error) => Err(repair_error),
                },
                None => Err(io::Error::other("dead-letter file closed")),
            };
            if repair.is_err() {
                self.broken = true;
            }
            return Err(StorageError::Io(error));
        }
        self.bytes_len += bytes.len() as u64;
        self.keys.insert(key);
        self.entries.push(entry.clone());
        Ok(true)
    }

    fn record_replicated(&mut self, entry: &DeadLetterEntry) -> bool {
        let key = (
            entry.group.as_str().to_string(),
            entry.partition.0,
            entry.offset.0,
        );
        if self.keys.contains(&key) {
            return false;
        }
        self.keys.insert(key);
        self.entries.push(entry.clone());
        true
    }
}

pub(crate) fn encode_dlq_frame(entry: &DeadLetterEntry) -> Vec<u8> {
    encode_frame_version(DLQ_VERSION, 1, &encode_dlq_payload(entry))
}

fn encode_dlq_payload(entry: &DeadLetterEntry) -> Vec<u8> {
    let mut out = Vec::new();
    put_u32(&mut out, entry.partition.0);
    put_u64(&mut out, entry.offset.0);
    put_u64(&mut out, entry.producer_sequence);
    put_u32(&mut out, entry.attempt);
    put_u64(&mut out, entry.timestamp_ms);
    put_u16(&mut out, entry.group.as_str().len() as u16);
    put_u32(&mut out, entry.key.len() as u32);
    put_u32(&mut out, entry.value.len() as u32);
    put_u16(&mut out, entry.reason.len() as u16);
    out.extend_from_slice(entry.group.as_str().as_bytes());
    out.extend_from_slice(&entry.key);
    out.extend_from_slice(&entry.value);
    out.extend_from_slice(entry.reason.as_bytes());
    out
}

fn parse_dlq_payload(
    cursor: &mut Cursor<'_>,
    version: u8,
) -> Result<DeadLetterEntry, CoordinatorError> {
    let partition = PartitionId(cursor.u32()?);
    let offset = LogOffset(cursor.u64()?);
    let producer_sequence = cursor.u64()?;
    let attempt = cursor.u32()?;
    let timestamp_ms = cursor.u64()?;
    let group_len = cursor.u16()? as usize;
    let key_len = if version == DLQ_VERSION {
        cursor.u32()? as usize
    } else {
        cursor.u16()? as usize
    };
    let value_len = cursor.u32()? as usize;
    let reason_len = cursor.u16()? as usize;
    let group_bytes = cursor.take(group_len)?.to_vec();
    let group_text = std::str::from_utf8(&group_bytes)
        .map_err(|_| cursor.corrupt("invalid group id in dead-letter journal"))?;
    let group = GroupId::new(group_text)
        .map_err(|_| cursor.corrupt("invalid group id in dead-letter journal"))?;
    let key = cursor.take(key_len)?.to_vec();
    let value = cursor.take(value_len)?.to_vec();
    let reason_bytes = cursor.take(reason_len)?.to_vec();
    let reason = String::from_utf8_lossy(&reason_bytes).into_owned();
    cursor.finish()?;
    Ok(DeadLetterEntry {
        group,
        partition,
        offset,
        producer_sequence,
        attempt,
        timestamp_ms,
        key,
        value,
        reason,
    })
}

fn apply_journal_entry(
    inner: &mut Inner,
    kind: u8,
    payload: &[u8],
    path: &Path,
    base: u64,
) -> Result<(), CoordinatorError> {
    let mut cursor = Cursor::new(payload, path.to_path_buf(), base);
    match kind {
        KIND_META => {
            let next = cursor.u64()?;
            cursor.finish()?;
            if next > inner.next_delivery_id {
                inner.next_delivery_id = next;
            }
        }
        KIND_JOIN => {
            let partition = PartitionId(cursor.u32()?);
            let generation = cursor.u64()?;
            let group = cursor.group()?;
            cursor.finish()?;
            let state = inner.groups.entry((group, partition)).or_default();
            if generation > state.generation {
                state.generation = generation;
            }
            state.session_active = true;
        }
        KIND_DELIVER => {
            let partition = PartitionId(cursor.u32()?);
            let generation = cursor.u64()?;
            let delivery_id = cursor.u64()?;
            let offset = cursor.u64()?;
            let attempt = cursor.u32()?;
            let delivered_at = cursor.u64()?;
            let group = cursor.group()?;
            cursor.finish()?;
            let deadline = delivered_at.saturating_add(inner.ack_timeout_ms);
            let state = inner.groups.entry((group, partition)).or_default();
            if generation > state.generation {
                state.generation = generation;
            }
            state.pending.insert(
                offset,
                Pending {
                    delivery_id,
                    attempt,
                    state: PendingState::InFlight {
                        deadline_ms: deadline,
                    },
                },
            );
            let next = LogOffset(offset).inc();
            if next > state.next_offset {
                state.next_offset = next;
            }
            if delivery_id >= inner.next_delivery_id {
                inner.next_delivery_id = delivery_id.saturating_add(1);
            }
        }
        KIND_ACK => {
            let partition = PartitionId(cursor.u32()?);
            let _generation = cursor.u64()?;
            let _delivery_id = cursor.u64()?;
            let offset = cursor.u64()?;
            let group = cursor.group()?;
            cursor.finish()?;
            let state = inner.groups.entry((group, partition)).or_default();
            state.pending.remove(&offset);
            if offset >= state.committed.0 {
                state.resolved.insert(offset);
                state.advance_committed();
            }
        }
        KIND_NACK => {
            let partition = PartitionId(cursor.u32()?);
            let _generation = cursor.u64()?;
            let _delivery_id = cursor.u64()?;
            let offset = cursor.u64()?;
            let attempt = cursor.u32()?;
            let not_before = cursor.u64()?;
            let _group = cursor.group()?;
            let reason_len = cursor.u16()? as usize;
            let _reason = cursor.take(reason_len)?;
            cursor.finish()?;
            let group = _group;
            let state = inner.groups.entry((group, partition)).or_default();
            state.pending.insert(
                offset,
                Pending {
                    delivery_id: 0,
                    attempt,
                    state: PendingState::Retry {
                        not_before_ms: not_before,
                    },
                },
            );
            let next = LogOffset(offset).inc();
            if next > state.next_offset {
                state.next_offset = next;
            }
        }
        KIND_DEAD => {
            let partition = PartitionId(cursor.u32()?);
            let _generation = cursor.u64()?;
            let _delivery_id = cursor.u64()?;
            let offset = cursor.u64()?;
            let _attempt = cursor.u32()?;
            let _timestamp = cursor.u64()?;
            let group = cursor.group()?;
            cursor.finish()?;
            let state = inner.groups.entry((group, partition)).or_default();
            state.pending.remove(&offset);
            if offset >= state.committed.0 {
                state.resolved.insert(offset);
                state.advance_committed();
            }
        }
        KIND_LEGACY_COMMIT => {
            let partition = PartitionId(cursor.u32()?);
            let offset = LogOffset(cursor.u64()?);
            let group = cursor.group()?;
            cursor.finish()?;
            let state = inner.groups.entry((group, partition)).or_default();
            if offset > state.committed {
                state.committed = offset;
            }
            state.advance_committed();
            state.prune_below_committed();
        }
        KIND_GROUP_JOIN | KIND_GROUP_JOIN_V2 => {
            let epoch = cursor.u64()?;
            let group = cursor.group()?;
            let member_len = cursor.u16()? as usize;
            let member_bytes = cursor.take(member_len)?.to_vec();
            let member = String::from_utf8(member_bytes)
                .map_err(|_| cursor.corrupt("invalid member id in consumer journal"))?;
            let count = cursor.u32()? as usize;
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                partitions.push(PartitionId(cursor.u32()?));
            }
            let joined_heartbeat_ms = if kind == KIND_GROUP_JOIN_V2 {
                cursor.u64()?
            } else {
                0
            };
            cursor.finish()?;
            let membership = inner.memberships.entry(group).or_default();
            if epoch > membership.epoch {
                membership.epoch = epoch;
            }
            for partition in partitions {
                membership.partitions.insert(partition);
            }
            let member_state = membership.members.entry(member).or_insert(MemberState {
                last_heartbeat_ms: 0,
                owned: BTreeSet::new(),
            });
            if joined_heartbeat_ms > member_state.last_heartbeat_ms {
                member_state.last_heartbeat_ms = joined_heartbeat_ms;
            }
        }
        KIND_RELEASE => {
            let partition = PartitionId(cursor.u32()?);
            let generation = cursor.u64()?;
            let group = cursor.group()?;
            cursor.finish()?;
            let state = inner.groups.entry((group, partition)).or_default();
            if state.generation == generation {
                state.session_active = false;
            }
        }
        KIND_GROUP_LEAVE => {
            let epoch = cursor.u64()?;
            let group = cursor.group()?;
            let member_len = cursor.u16()? as usize;
            let member_bytes = cursor.take(member_len)?.to_vec();
            let member = String::from_utf8(member_bytes)
                .map_err(|_| cursor.corrupt("invalid member id in consumer journal"))?;
            cursor.finish()?;
            let membership = inner.memberships.entry(group).or_default();
            if epoch > membership.epoch {
                membership.epoch = epoch;
            }
            membership.members.remove(&member);
        }
        KIND_SNAPSHOT => {
            let partition = PartitionId(cursor.u32()?);
            let generation = cursor.u64()?;
            let committed = LogOffset(cursor.u64()?);
            let next_offset = LogOffset(cursor.u64()?);
            let resolved_count = cursor.u32()? as usize;
            let mut resolved = BTreeSet::new();
            for _ in 0..resolved_count {
                resolved.insert(cursor.u64()?);
            }
            let pending_count = cursor.u32()? as usize;
            let mut pending = BTreeMap::new();
            for _ in 0..pending_count {
                let offset = cursor.u64()?;
                let attempt = cursor.u32()?;
                let delivery_id = cursor.u64()?;
                let state_kind = cursor.u8()?;
                let due = cursor.u64()?;
                let pending_state = match state_kind {
                    0 => PendingState::InFlight { deadline_ms: due },
                    1 => PendingState::Retry { not_before_ms: due },
                    _ => return Err(cursor.corrupt("invalid snapshot pending state")),
                };
                pending.insert(
                    offset,
                    Pending {
                        delivery_id,
                        attempt,
                        state: pending_state,
                    },
                );
            }
            let group = cursor.group()?;
            let owner = if cursor.pos < cursor.bytes.len() {
                match cursor.u8()? {
                    0 => None,
                    1 => {
                        let owner_len = cursor.u16()? as usize;
                        let owner_bytes = cursor.take(owner_len)?.to_vec();
                        Some(String::from_utf8(owner_bytes).map_err(|_| {
                            cursor.corrupt("invalid owner in consumer journal snapshot")
                        })?)
                    }
                    _ => return Err(cursor.corrupt("invalid owner flag in snapshot")),
                }
            } else {
                None
            };
            cursor.finish()?;
            inner.groups.insert(
                (group, partition),
                GroupState {
                    committed,
                    generation,
                    session_active: false,
                    next_offset,
                    pending,
                    resolved,
                    last_activity_ms: 0,
                    owner,
                },
            );
        }
        _ => return Err(cursor.corrupt("unknown consumer journal entry kind")),
    }
    Ok(())
}

impl ConsumerCoordinator {
    pub async fn open(
        root: &Path,
        segment_config: SegmentConfig,
        visibility: Arc<dyn VisibilityBoundary>,
        config: ConsumerConfig,
        clock: Arc<dyn Clock>,
        metrics: Option<Arc<Metrics>>,
    ) -> Result<Self, CoordinatorError> {
        config.validate()?;
        tokio::fs::create_dir_all(root).await?;
        let dlq_store = DlqStore::open(root).await?;
        let dead_letters = dlq_store.entries.clone();
        let journal_path = root.join(CONSUMER_JOURNAL_FILE);
        let mut inner = Inner {
            file: None,
            path: journal_path.clone(),
            bytes_len: 0,
            groups: HashMap::new(),
            memberships: HashMap::new(),
            next_delivery_id: 1,
            ack_timeout_ms: config.ack_timeout_ms,
            broken: false,
            journal_fail: false,
            hook: None,
        };
        if !journal_path.exists() {
            let created = File::create(&journal_path).await?;
            created.sync_all().await?;
            drop(created);
            sync_dir(root).await?;
        } else {
            let bytes = tokio::fs::read(&journal_path).await?;
            let mut pos = 0usize;
            let mut torn: Option<usize> = None;
            while pos < bytes.len() {
                if bytes.len() - pos < 4 {
                    torn = Some(pos);
                    break;
                }
                let entry_len =
                    u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                let total = match 4usize.checked_add(entry_len) {
                    Some(value) => value,
                    None => {
                        torn = Some(pos);
                        break;
                    }
                };
                if entry_len < 6 {
                    if pos + total >= bytes.len() {
                        torn = Some(pos);
                        break;
                    }
                    return Err(StorageError::Corruption {
                        path: journal_path.clone(),
                        byte_offset: pos as u64,
                        reason: "consumer journal corrupt",
                    }
                    .into());
                }
                if pos + total > bytes.len() {
                    torn = Some(pos);
                    break;
                }
                let is_final = pos + total >= bytes.len();
                let version = bytes[pos + 4];
                let kind = bytes[pos + 9];
                let stored_crc = u32::from_be_bytes(bytes[pos + 5..pos + 9].try_into().unwrap());
                let mut crc_data = Vec::with_capacity(entry_len - 4);
                crc_data.push(version);
                crc_data.push(kind);
                crc_data.extend_from_slice(&bytes[pos + 10..pos + total]);
                if version != JOURNAL_VERSION || crc32(&crc_data) != stored_crc {
                    if is_final {
                        torn = Some(pos);
                        break;
                    }
                    return Err(StorageError::Corruption {
                        path: journal_path.clone(),
                        byte_offset: pos as u64,
                        reason: "consumer journal corrupt",
                    }
                    .into());
                }
                match apply_journal_entry(
                    &mut inner,
                    kind,
                    &bytes[pos + 10..pos + total],
                    &journal_path,
                    (pos + 10) as u64,
                ) {
                    Ok(()) => {}
                    Err(error) => {
                        if is_final {
                            torn = Some(pos);
                            break;
                        }
                        return Err(error);
                    }
                }
                pos += total;
            }
            if let Some(valid_end) = torn {
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&journal_path)
                    .await?;
                file.set_len(valid_end as u64).await?;
                file.sync_all().await?;
                inner.bytes_len = valid_end as u64;
            } else {
                inner.bytes_len = bytes.len() as u64;
            }
        }
        let now_ms = clock.now_ms();
        for state in inner.groups.values_mut() {
            if state.last_activity_ms == 0 {
                state.last_activity_ms = now_ms;
            }
            state.session_active = false;
            for pending in state.pending.values_mut() {
                if pending.state.is_in_flight() {
                    pending.delivery_id = 0;
                    pending.state = PendingState::Retry {
                        not_before_ms: now_ms,
                    };
                }
            }
        }
        {
            let membership_groups: Vec<GroupId> = inner.memberships.keys().cloned().collect();
            for group in membership_groups {
                let (members, partitions): (Vec<String>, Vec<PartitionId>) = {
                    let membership = &inner.memberships[&group];
                    (
                        membership.members.keys().cloned().collect(),
                        membership.partitions.iter().copied().collect(),
                    )
                };
                let assignment = compute_range_assignment(&members, &partitions);
                let membership = inner.memberships.get_mut(&group).expect("membership");
                for member_state in membership.members.values_mut() {
                    if member_state.last_heartbeat_ms == 0 {
                        member_state.last_heartbeat_ms = now_ms;
                    }
                    member_state.owned = BTreeSet::new();
                }
                for (member_id, owned) in &assignment {
                    for partition in owned {
                        let state = inner.groups.entry((group.clone(), *partition)).or_default();
                        state.owner = Some(member_id.clone());
                    }
                    if let Some(member_state) = membership.members.get_mut(member_id) {
                        member_state.owned = owned.clone();
                    }
                }
            }
        }
        let keys: Vec<(GroupId, PartitionId)> = inner.groups.keys().cloned().collect();
        for (group, partition) in &keys {
            let legacy = load_committed(root, group, *partition).await?;
            if let Some(state) = inner.groups.get_mut(&(group.clone(), *partition)) {
                if legacy > state.committed {
                    state.committed = legacy;
                    state.advance_committed();
                    state.prune_below_committed();
                }
            }
        }
        for entry in &dead_letters {
            let state = inner
                .groups
                .entry((entry.group.clone(), entry.partition))
                .or_default();
            state.pending.remove(&entry.offset.0);
            if entry.offset.0 >= state.committed.0 {
                state.resolved.insert(entry.offset.0);
                state.advance_committed();
            }
            let next = entry.offset.inc();
            if next > state.next_offset {
                state.next_offset = next;
            }
        }
        inner.file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .await?,
        );
        Ok(Self {
            root: root.to_path_buf(),
            segment_config,
            visibility,
            config,
            clock,
            metrics,
            inner: Mutex::new(inner),
            dlq: Arc::new(Mutex::new(dlq_store)),
        })
    }

    fn gauge_dec(&self, counter: &AtomicU64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            Some(value.saturating_sub(1))
        });
    }

    fn gauge_inc(&self, counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    async fn ensure_group(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<(), CoordinatorError> {
        let key = (group.clone(), partition);
        if inner.groups.contains_key(&key) {
            return Ok(());
        }
        let legacy = match load_committed_if_present(&self.root, group, partition).await? {
            Some(offset) => offset,
            None => crate::storage::retained_start(&self.root, partition).await?,
        };
        let mut state = GroupState {
            committed: legacy,
            ..GroupState::default()
        };
        state.prune_below_committed();
        inner.groups.insert(key, state);
        Ok(())
    }

    async fn append_entries(
        &self,
        inner: &mut Inner,
        entries: &[Vec<u8>],
    ) -> Result<(), CoordinatorError> {
        if entries.is_empty() {
            return Ok(());
        }
        if inner.journal_fail {
            return Err(
                StorageError::Io(io::Error::other("injected consumer journal failure")).into(),
            );
        }
        if inner.broken {
            return Err(
                StorageError::Io(io::Error::other("consumer journal requires recovery")).into(),
            );
        }
        if let Some(hook) = inner.hook.clone() {
            // One Raft entry per batch: all-or-nothing across followers.
            let mut frame = Vec::new();
            for entry in entries {
                frame.extend_from_slice(entry);
            }
            hook.replicate(ReplicatedFrame::Consumer(frame.clone()))
                .await?;
            inner.bytes_len += frame.len() as u64;
            return Ok(());
        }
        let mut buf = Vec::new();
        for entry in entries {
            buf.extend_from_slice(entry);
        }
        let start_len = inner.bytes_len;
        let append_result = {
            let file = inner.file.as_mut().expect("consumer journal open");
            match file.write_all(&buf).await {
                Ok(()) => file.sync_all().await,
                Err(error) => Err(error),
            }
        };
        if let Err(error) = append_result {
            let repair = match inner.file.as_mut() {
                Some(file) => match file.set_len(start_len).await {
                    Ok(()) => file.sync_all().await,
                    Err(repair_error) => Err(repair_error),
                },
                None => Err(io::Error::other("consumer journal closed")),
            };
            if repair.is_err() {
                inner.broken = true;
            }
            return Err(StorageError::Io(error).into());
        }
        inner.bytes_len += buf.len() as u64;
        Ok(())
    }

    async fn append_entry(
        &self,
        inner: &mut Inner,
        entry: Vec<u8>,
    ) -> Result<(), CoordinatorError> {
        self.append_entries(inner, std::slice::from_ref(&entry))
            .await
    }

    async fn mirror_committed(
        &self,
        group: &GroupId,
        partition: PartitionId,
        committed: LogOffset,
        advanced: u64,
    ) {
        if advanced == 0 {
            return;
        }
        if let Err(error) = persist_committed(&self.root, group, partition, committed).await {
            tracing::warn!(error = %error, group = %group, partition = %partition, "legacy offset mirror failed; consumer journal remains authoritative");
        }
        if let Some(metrics) = &self.metrics {
            metrics.inc_n(&metrics.consumer_committed_advancement, advanced);
        }
    }

    async fn read_at(
        &self,
        partition: PartitionId,
        offset: LogOffset,
    ) -> Result<StoredRecord, CoordinatorError> {
        let mut reader =
            LogReader::open(&self.root, partition, self.segment_config, offset).await?;
        match reader.next_record().await? {
            Some(record) if record.offset == offset => Ok(record),
            _ => Err(StorageError::Corruption {
                path: self.root.clone(),
                byte_offset: offset.0,
                reason: "pending offset not found in log",
            }
            .into()),
        }
    }

    async fn read_many_at(
        &self,
        partition: PartitionId,
        offsets: &[LogOffset],
    ) -> Result<Vec<StoredRecord>, CoordinatorError> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }
        let mut reader =
            LogReader::open(&self.root, partition, self.segment_config, offsets[0]).await?;
        let mut out = Vec::with_capacity(offsets.len());
        let mut index = 0usize;
        while index < offsets.len() {
            match reader.next_record().await? {
                Some(record) => {
                    if record.offset == offsets[index] {
                        out.push(record);
                        index += 1;
                    }
                }
                None => {
                    return Err(StorageError::Corruption {
                        path: self.root.clone(),
                        byte_offset: offsets[index].0,
                        reason: "pending offset not found in log",
                    }
                    .into());
                }
            }
        }
        Ok(out)
    }

    fn revoke_in_flight(&self, state: &mut GroupState, now_ms: u64) {
        for pending in state.pending.values_mut() {
            if pending.state.is_in_flight() {
                pending.delivery_id = 0;
                pending.state = PendingState::Retry {
                    not_before_ms: now_ms,
                };
                if let Some(metrics) = &self.metrics {
                    self.gauge_dec(&metrics.consumer_in_flight);
                }
            }
        }
    }

    async fn fence_partition(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        partition: PartitionId,
        owner: Option<String>,
        active: bool,
    ) -> Result<u64, CoordinatorError> {
        self.ensure_group(inner, group, partition).await?;
        let generation = {
            let state = inner
                .groups
                .get(&(group.clone(), partition))
                .expect("group ensured");
            state
                .generation
                .checked_add(1)
                .ok_or(CoordinatorError::InvalidConfig(
                    "consumer generation exhausted",
                ))?
        };
        let mut payload = Vec::new();
        put_u32(&mut payload, partition.0);
        put_u64(&mut payload, generation);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        self.append_entry(inner, encode_frame(KIND_JOIN, &payload))
            .await?;
        let now_ms = self.now_ms();
        let state = inner
            .groups
            .get_mut(&(group.clone(), partition))
            .expect("group ensured");
        self.revoke_in_flight(state, now_ms);
        state.generation = generation;
        state.session_active = active;
        state.owner = owner;
        state.last_activity_ms = now_ms;
        Ok(generation)
    }

    pub async fn join(
        &self,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<JoinOutcome, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        let committed = inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured")
            .committed;
        let generation = self
            .fence_partition(&mut inner, group, partition, None, true)
            .await?;
        if let Some(membership) = inner.memberships.get_mut(group) {
            membership.partitions.remove(&partition);
            let members: Vec<String> = membership.members.keys().cloned().collect();
            let partitions: Vec<PartitionId> = membership.partitions.iter().copied().collect();
            let assignment = compute_range_assignment(&members, &partitions);
            for (member_id, owned) in assignment {
                if let Some(member_state) = membership.members.get_mut(&member_id) {
                    member_state.owned = owned;
                }
            }
        }
        if let Some(metrics) = &self.metrics {
            metrics.inc(&metrics.consumer_session_joins);
        }
        self.maybe_compact(&mut inner).await;
        Ok(JoinOutcome {
            generation,
            committed,
        })
    }

    fn group_join_payload(
        epoch: u64,
        group: &GroupId,
        member_id: &str,
        partitions: &[PartitionId],
    ) -> Vec<u8> {
        let mut payload = Vec::new();
        put_u64(&mut payload, epoch);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        put_u16(&mut payload, member_id.len() as u16);
        payload.extend_from_slice(member_id.as_bytes());
        put_u32(&mut payload, partitions.len() as u32);
        for partition in partitions {
            put_u32(&mut payload, partition.0);
        }
        payload
    }

    fn group_leave_payload(epoch: u64, group: &GroupId, member_id: &str) -> Vec<u8> {
        let mut payload = Vec::new();
        put_u64(&mut payload, epoch);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        put_u16(&mut payload, member_id.len() as u16);
        payload.extend_from_slice(member_id.as_bytes());
        payload
    }

    async fn rebalance(
        &self,
        inner: &mut Inner,
        group: &GroupId,
    ) -> Result<Vec<(PartitionId, u64)>, CoordinatorError> {
        let (members, partitions): (Vec<String>, Vec<PartitionId>) =
            match inner.memberships.get(group) {
                Some(membership) => (
                    membership.members.keys().cloned().collect(),
                    membership.partitions.iter().copied().collect(),
                ),
                None => return Ok(Vec::new()),
            };
        let assignment = compute_range_assignment(&members, &partitions);
        let mut desired: BTreeMap<PartitionId, Option<String>> = partitions
            .iter()
            .map(|partition| (*partition, None))
            .collect();
        for (member_id, owned) in &assignment {
            for partition in owned {
                desired.insert(*partition, Some(member_id.clone()));
            }
        }
        if let Some(membership) = inner.memberships.get_mut(group) {
            for (member_id, owned) in &assignment {
                if let Some(member_state) = membership.members.get_mut(member_id) {
                    member_state.owned = owned.clone();
                }
            }
        }
        let mut changes: Vec<(PartitionId, Option<String>)> = Vec::new();
        for (partition, owner) in &desired {
            let current = inner
                .groups
                .get(&(group.clone(), *partition))
                .map(|state| state.owner.clone());
            let current = match current {
                Some(owner) => owner,
                None => continue,
            };
            if current != *owner {
                changes.push((*partition, owner.clone()));
            }
        }
        let mut generations: Vec<(PartitionId, u64)> = Vec::new();
        let mut fenced: std::collections::BTreeSet<PartitionId> = std::collections::BTreeSet::new();
        for (partition, owner) in changes {
            let active = owner.is_some();
            let generation = self
                .fence_partition(inner, group, partition, owner, active)
                .await?;
            generations.push((partition, generation));
            fenced.insert(partition);
        }
        // Cluster failover rejoin: membership/ownership replayed from
        // the replicated journal, but open() starts every session
        // inactive. If the assignment is unchanged, `changes` above
        // is empty and no fence runs — yet check_session() requires
        // session_active, so fetch/ack would fail forever. Treat an
        // owned-but-inactive partition as a change: fence_partition
        // bumps the generation, appends+replicates KIND_JOIN, and
        // sets session_active=true (fencing the prior leader's
        // in-flight deliveries, which is exactly the desired
        // at-least-once redelivery). Previously this block only ran
        // when the OWNER changed.
        let mut reactivate: Vec<(PartitionId, Option<String>)> = Vec::new();
        for (partition, owner) in &desired {
            if owner.is_some() {
                if let Some(state) = inner.groups.get(&(group.clone(), *partition)) {
                    if !state.session_active {
                        reactivate.push((*partition, owner.clone()));
                    }
                }
            }
        }
        let already = |p: &PartitionId| fenced.contains(p);
        for (partition, owner) in reactivate {
            if already(&partition) {
                continue;
            }
            let generation = self
                .fence_partition(inner, group, partition, owner, true)
                .await?;
            generations.push((partition, generation));
        }
        Ok(generations)
    }

    async fn expire_members(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        now_ms: u64,
        exclude: Option<&str>,
    ) -> Result<bool, CoordinatorError> {
        let expired: Vec<String> = match inner.memberships.get(group) {
            Some(membership) => membership
                .members
                .iter()
                .filter(|(member_id, state)| {
                    Some(member_id.as_str()) != exclude
                        && now_ms.saturating_sub(state.last_heartbeat_ms)
                            > self.config.member_lease_ms
                })
                .map(|(member_id, _)| member_id.clone())
                .collect(),
            None => Vec::new(),
        };
        if expired.is_empty() {
            return Ok(false);
        }
        let new_epoch = inner
            .memberships
            .get(group)
            .expect("membership")
            .epoch
            .checked_add(1)
            .ok_or(CoordinatorError::InvalidConfig("group epoch exhausted"))?;
        let entries: Vec<Vec<u8>> = expired
            .iter()
            .map(|member_id| {
                encode_frame(
                    KIND_GROUP_LEAVE,
                    &Self::group_leave_payload(new_epoch, group, member_id),
                )
            })
            .collect();
        self.append_entries(inner, &entries).await?;
        let membership = inner.memberships.get_mut(group).expect("membership");
        membership.epoch = new_epoch;
        for member_id in &expired {
            membership.members.remove(member_id);
        }
        self.rebalance(inner, group).await?;
        Ok(true)
    }

    pub async fn join_group(
        &self,
        group: &GroupId,
        member_id: &MemberId,
        partitions: &[PartitionId],
    ) -> Result<GroupJoinOutcome, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        for partition in partitions {
            self.ensure_group(&mut inner, group, *partition).await?;
        }
        let now_ms = self.now_ms();
        self.expire_members(&mut inner, group, now_ms, Some(member_id.as_str()))
            .await?;
        let new_epoch = {
            let membership = inner.memberships.entry(group.clone()).or_default();
            membership
                .epoch
                .checked_add(1)
                .ok_or(CoordinatorError::InvalidConfig("group epoch exhausted"))?
        };
        let mut payload =
            Self::group_join_payload(new_epoch, group, member_id.as_str(), partitions);
        put_u64(&mut payload, now_ms);
        self.append_entry(&mut inner, encode_frame(KIND_GROUP_JOIN_V2, &payload))
            .await?;
        {
            let membership = inner.memberships.get_mut(group).expect("membership");
            membership.epoch = new_epoch;
            for partition in partitions {
                membership.partitions.insert(*partition);
            }
            membership
                .members
                .entry(member_id.as_str().to_string())
                .or_insert(MemberState {
                    last_heartbeat_ms: now_ms,
                    owned: BTreeSet::new(),
                })
                .last_heartbeat_ms = now_ms;
        }
        self.rebalance(&mut inner, group).await?;
        if let Some(metrics) = &self.metrics {
            metrics.inc(&metrics.consumer_session_joins);
        }
        self.maybe_compact(&mut inner).await;
        let (epoch, owned) = self.member_owned(&inner, group, member_id.as_str());
        Ok(GroupJoinOutcome { epoch, owned })
    }

    fn member_owned(
        &self,
        inner: &Inner,
        group: &GroupId,
        member_id: &str,
    ) -> (u64, Vec<(PartitionId, u64)>) {
        let membership = match inner.memberships.get(group) {
            Some(membership) => membership,
            None => return (0, Vec::new()),
        };
        let owned = membership
            .members
            .get(member_id)
            .map(|state| state.owned.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        let mut result = Vec::with_capacity(owned.len());
        for partition in owned {
            let generation = inner
                .groups
                .get(&(group.clone(), partition))
                .map(|state| state.generation)
                .unwrap_or(0);
            result.push((partition, generation));
        }
        (membership.epoch, result)
    }

    pub async fn expire_all(&self) -> Result<bool, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        let now_ms = self.now_ms();
        let groups: Vec<GroupId> = inner.memberships.keys().cloned().collect();
        let mut changed = false;
        for group in &groups {
            if self.expire_members(&mut inner, group, now_ms, None).await? {
                changed = true;
            }
        }
        Ok(changed)
    }

    pub async fn heartbeat(
        &self,
        group: &GroupId,
        member_id: &MemberId,
        epoch: u64,
    ) -> Result<GroupJoinOutcome, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        let now_ms = self.now_ms();
        self.expire_members(&mut inner, group, now_ms, Some(member_id.as_str()))
            .await?;
        let current_epoch = {
            let membership = match inner.memberships.get(group) {
                Some(membership) => membership,
                None => return Err(CoordinatorError::StaleSession),
            };
            if !membership.members.contains_key(member_id.as_str()) {
                self.fencing_failure();
                return Err(CoordinatorError::StaleSession);
            }
            membership.epoch
        };
        if epoch != current_epoch {
            self.fencing_failure();
            return Err(CoordinatorError::StaleSession);
        }
        if let Some(membership) = inner.memberships.get_mut(group) {
            if let Some(member_state) = membership.members.get_mut(member_id.as_str()) {
                member_state.last_heartbeat_ms = now_ms;
            }
        }
        let needs_reactivation = inner.groups.iter().any(|((g, partition), state)| {
            g == group
                && state.owner.as_deref() == Some(member_id.as_str())
                && inner.memberships.get(group).is_some_and(|m| {
                    m.members
                        .get(member_id.as_str())
                        .is_some_and(|member| member.owned.contains(partition))
                })
                && !state.session_active
        });
        if needs_reactivation {
            self.rebalance(&mut inner, group).await?;
        }
        let (epoch, owned) = self.member_owned(&inner, group, member_id.as_str());
        Ok(GroupJoinOutcome { epoch, owned })
    }

    pub async fn leave_group(
        &self,
        group: &GroupId,
        member_id: &MemberId,
        epoch: u64,
    ) -> Result<(), CoordinatorError> {
        let mut inner = self.inner.lock().await;
        let current_epoch = {
            let membership = match inner.memberships.get(group) {
                Some(membership) => membership,
                None => return Err(CoordinatorError::StaleSession),
            };
            if !membership.members.contains_key(member_id.as_str()) || membership.epoch != epoch {
                self.fencing_failure();
                return Err(CoordinatorError::StaleSession);
            }
            membership.epoch
        };
        let new_epoch = current_epoch
            .checked_add(1)
            .ok_or(CoordinatorError::InvalidConfig("group epoch exhausted"))?;
        let payload = Self::group_leave_payload(new_epoch, group, member_id.as_str());
        self.append_entry(&mut inner, encode_frame(KIND_GROUP_LEAVE, &payload))
            .await?;
        {
            let membership = inner.memberships.get_mut(group).expect("membership");
            membership.epoch = new_epoch;
            membership.members.remove(member_id.as_str());
        }
        self.rebalance(&mut inner, group).await?;
        self.maybe_compact(&mut inner).await;
        Ok(())
    }

    pub async fn group_members(&self, group: &GroupId) -> Vec<MemberInfo> {
        let inner = self.inner.lock().await;
        match inner.memberships.get(group) {
            Some(membership) => membership
                .members
                .iter()
                .map(|(member_id, state)| MemberInfo {
                    member_id: MemberId(member_id.clone()),
                    owned: state.owned.iter().copied().collect(),
                    last_heartbeat_ms: state.last_heartbeat_ms,
                    epoch: membership.epoch,
                })
                .collect(),
            None => Vec::new(),
        }
    }

    pub async fn release_session(
        &self,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
    ) -> Result<(), CoordinatorError> {
        let mut inner = self.inner.lock().await;
        let now_ms = self.now_ms();
        let applies = inner
            .groups
            .get(&(group.clone(), partition))
            .is_some_and(|state| state.session_active && state.generation == generation);
        if !applies {
            return Ok(());
        }
        // Persist (and replicate, when a hook is attached) BEFORE the
        // local mutation, so a disconnect release can never be known
        // only to this node: on failover replay the KIND_RELEASE frame
        // fences the session deterministically. Mirrors fence_partition.
        let mut payload = Vec::new();
        put_u32(&mut payload, partition.0);
        put_u64(&mut payload, generation);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        self.append_entry(&mut inner, encode_frame(KIND_RELEASE, &payload))
            .await?;
        if let Some(state) = inner.groups.get_mut(&(group.clone(), partition)) {
            if state.session_active && state.generation == generation {
                self.revoke_in_flight(state, now_ms);
                state.session_active = false;
            }
        }
        Ok(())
    }

    pub async fn retention_pins(&self) -> Vec<(PartitionId, LogOffset)> {
        let inner = self.inner.lock().await;
        let mut pins: Vec<(PartitionId, LogOffset)> = inner
            .groups
            .iter()
            .map(|((_, partition), state)| (*partition, state.committed))
            .collect();
        pins.sort();
        pins
    }

    pub async fn committed_offset(
        &self,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<LogOffset, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        Ok(inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured")
            .committed)
    }

    pub async fn lag(
        &self,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<u64, CoordinatorError> {
        let committed = self.committed_offset(group, partition).await?;
        Ok(self
            .visibility
            .visible_end(partition)
            .0
            .saturating_sub(committed.0))
    }

    pub async fn group_status(
        &self,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<Option<GroupStatus>, CoordinatorError> {
        let inner = self.inner.lock().await;
        Ok(inner
            .groups
            .get(&(group.clone(), partition))
            .map(|state| GroupStatus {
                committed: state.committed,
                generation: state.generation,
                session_active: state.session_active,
                next_offset: state.next_offset,
                pending: state.pending.len(),
                in_flight: state.in_flight_count(),
                resolved_ahead: state.resolved.len(),
            }))
    }

    pub async fn consumer_pins(&self, partition: PartitionId) -> Vec<GroupPin> {
        let inner = self.inner.lock().await;
        let mut pins: Vec<GroupPin> = inner
            .groups
            .iter()
            .filter(|((_, pinned_partition), _)| *pinned_partition == partition)
            .map(|((group, _), state)| GroupPin {
                group: group.clone(),
                committed: state.committed,
                session_active: state.session_active,
                generation: state.generation,
                last_activity_ms: state.last_activity_ms,
            })
            .collect();
        pins.sort_by(|a, b| a.group.as_str().cmp(b.group.as_str()));
        pins
    }

    fn touch_activity(&self, inner: &mut Inner, group: &GroupId, partition: PartitionId) {
        let now_ms = self.now_ms();
        if let Some(state) = inner.groups.get_mut(&(group.clone(), partition)) {
            state.last_activity_ms = now_ms;
        }
    }

    async fn check_not_expired(
        &self,
        offset: LogOffset,
        partition: PartitionId,
    ) -> Result<(), CoordinatorError> {
        let start = crate::storage::retained_start(&self.root, partition).await?;
        if offset.0 < start.0 {
            return Err(CoordinatorError::OffsetExpired {
                offset,
                start,
                end: self.visibility.visible_end(partition),
            });
        }
        Ok(())
    }

    #[doc(hidden)]
    pub async fn set_journal_failure(&self, fail: bool) {
        let mut inner = self.inner.lock().await;
        inner.journal_fail = fail;
    }

    pub async fn set_replication_hook(&self, hook: Option<Arc<dyn ReplicationHook>>) {
        let mut inner = self.inner.lock().await;
        inner.hook = hook;
    }

    pub async fn set_dlq_write_failure(&self, fail: bool) {
        let mut dlq = self.dlq.lock().await;
        dlq.fail_writes = fail;
    }

    pub async fn dead_letters(&self) -> Vec<DeadLetterEntry> {
        self.dlq.lock().await.entries.clone()
    }

    fn check_session(
        &self,
        inner: &Inner,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
    ) -> Result<(), CoordinatorError> {
        let state = inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured");
        if !state.session_active || state.generation != generation {
            self.fencing_failure();
            return Err(CoordinatorError::StaleSession);
        }
        Ok(())
    }

    pub async fn fetch(
        &self,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        max_records: u32,
    ) -> Result<Vec<DeliveredRecord>, CoordinatorError> {
        self.fetch_bounded(group, partition, generation, max_records, usize::MAX)
            .await
    }

    pub async fn fetch_bounded(
        &self,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        max_records: u32,
        max_response_bytes: usize,
    ) -> Result<Vec<DeliveredRecord>, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        self.check_session(&inner, group, partition, generation)?;
        let committed_now = inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured")
            .committed;
        self.check_not_expired(committed_now, partition).await?;
        self.touch_activity(&mut inner, group, partition);
        let now_ms = self.now_ms();
        self.sweep_locked(&mut inner, group, partition, now_ms)
            .await?;
        let (committed, next_offset, capacity) = {
            let state = inner
                .groups
                .get(&(group.clone(), partition))
                .expect("group ensured");
            let capacity = self
                .config
                .max_in_flight
                .saturating_sub(state.in_flight_count())
                .min(max_records as usize);
            (state.committed, state.next_offset, capacity)
        };
        if capacity == 0 {
            return Ok(Vec::new());
        }
        let visible_end = self.visibility.visible_end(partition);
        let mut candidates: Vec<(LogOffset, StoredRecord, u32)> = Vec::new();
        let mut used_bytes: usize = 0;
        {
            let retry_due: Vec<(LogOffset, u32)> = {
                let state = inner
                    .groups
                    .get(&(group.clone(), partition))
                    .expect("group ensured");
                state
                    .pending
                    .iter()
                    .filter(|(offset, pending)| {
                        matches!(pending.state, PendingState::Retry { not_before_ms } if not_before_ms <= now_ms)
                            && **offset >= committed.0
                            && pending.attempt < self.config.max_attempts
                    })
                    .map(|(offset, pending)| (LogOffset(*offset), pending.attempt))
                    .collect()
            };
            let retry_offsets: Vec<LogOffset> =
                retry_due.iter().map(|(offset, _)| *offset).collect();
            let retry_records = self.read_many_at(partition, &retry_offsets).await?;
            for ((offset, attempt), record) in retry_due.into_iter().zip(retry_records) {
                if candidates.len() >= capacity {
                    break;
                }
                let size = encoded_reliable_size(&record);
                if !record_fits_reliable_frame(&record, max_response_bytes) {
                    if candidates.is_empty() {
                        self.deadletter_locked(
                            &mut inner,
                            group,
                            partition,
                            generation,
                            0,
                            offset,
                            attempt,
                            "record exceeds reliable fetch frame budget",
                        )
                        .await?;
                        continue;
                    }
                    break;
                }
                if used_bytes + size > max_response_bytes {
                    break;
                }
                used_bytes += size;
                candidates.push((offset, record, attempt));
            }
        }
        if candidates.len() < capacity && next_offset < visible_end {
            let mut reader =
                LogReader::open(&self.root, partition, self.segment_config, next_offset).await?;
            while candidates.len() < capacity && reader.next_offset() < visible_end {
                match reader.next_record().await? {
                    Some(record) => {
                        let offset = record.offset;
                        let already_pending = inner
                            .groups
                            .get(&(group.clone(), partition))
                            .map(|state| state.pending.contains_key(&offset.0))
                            .unwrap_or(false);
                        if already_pending {
                            continue;
                        }
                        let size = encoded_reliable_size(&record);
                        if !record_fits_reliable_frame(&record, max_response_bytes) {
                            if candidates.is_empty() {
                                self.deadletter_locked(
                                    &mut inner,
                                    group,
                                    partition,
                                    generation,
                                    0,
                                    offset,
                                    0,
                                    "record exceeds reliable fetch frame budget",
                                )
                                .await?;
                                continue;
                            }
                            break;
                        }
                        if used_bytes + size > max_response_bytes {
                            break;
                        }
                        used_bytes += size;
                        candidates.push((offset, record, 0));
                    }
                    None => break,
                }
            }
        }
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::with_capacity(candidates.len());
        let mut planned: Vec<DeliveredRecord> = Vec::with_capacity(candidates.len());
        for (offset, record, previous_attempt) in &candidates {
            let attempt = previous_attempt.saturating_add(1);
            let delivery_id = inner.next_delivery_id;
            inner.next_delivery_id = inner.next_delivery_id.saturating_add(1).max(1);
            let mut payload = Vec::new();
            group_payload(
                &mut payload,
                partition,
                generation,
                delivery_id,
                *offset,
                group,
            );
            payload.truncate(payload.len() - (2 + group.as_str().len()));
            put_u32(&mut payload, attempt);
            put_u64(&mut payload, now_ms);
            put_u16(&mut payload, group.as_str().len() as u16);
            payload.extend_from_slice(group.as_str().as_bytes());
            entries.push(encode_frame(KIND_DELIVER, &payload));
            planned.push(DeliveredRecord {
                delivery_id,
                offset: *offset,
                producer_sequence: record.producer_sequence,
                attempt,
                key: record.key.clone(),
                value: record.value.clone(),
            });
        }
        self.append_entries(&mut inner, &entries).await?;
        let deadline = now_ms.saturating_add(self.config.ack_timeout_ms);
        let state = inner
            .groups
            .get_mut(&(group.clone(), partition))
            .expect("group ensured");
        for delivered in &planned {
            state.pending.insert(
                delivered.offset.0,
                Pending {
                    delivery_id: delivered.delivery_id,
                    attempt: delivered.attempt,
                    state: PendingState::InFlight {
                        deadline_ms: deadline,
                    },
                },
            );
            let next = delivered.offset.inc();
            if next > state.next_offset {
                state.next_offset = next;
            }
            if let Some(metrics) = &self.metrics {
                metrics.inc(&metrics.consumer_delivered);
                if delivered.attempt > 1 {
                    metrics.inc(&metrics.consumer_redeliveries);
                }
                self.gauge_inc(&metrics.consumer_in_flight);
            }
        }
        self.maybe_compact(&mut inner).await;
        Ok(planned)
    }

    fn fencing_failure(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.inc(&metrics.consumer_fencing_failures);
        }
    }

    pub async fn ack(
        &self,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        delivery_id: u64,
        offset: LogOffset,
    ) -> Result<AckOutcome, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        self.check_session(&inner, group, partition, generation)?;
        self.check_not_expired(offset, partition).await?;
        self.sweep_locked(&mut inner, group, partition, self.now_ms())
            .await?;
        let pending = {
            let state = inner
                .groups
                .get(&(group.clone(), partition))
                .expect("group ensured");
            if offset.0 < state.committed.0 || state.resolved.contains(&offset.0) {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_duplicate_acks);
                }
                return Err(CoordinatorError::DuplicateDelivery);
            }
            state.pending.get(&offset.0).copied()
        };
        let pending = match pending {
            Some(pending) if pending.delivery_id == delivery_id && delivery_id != 0 => pending,
            _ => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_invalid_deliveries);
                }
                return Err(CoordinatorError::InvalidDelivery);
            }
        };
        self.touch_activity(&mut inner, group, partition);
        let mut payload = Vec::new();
        group_payload(
            &mut payload,
            partition,
            generation,
            delivery_id,
            offset,
            group,
        );
        self.append_entry(&mut inner, encode_frame(KIND_ACK, &payload))
            .await?;
        let (committed, advanced, was_in_flight) = {
            let state = inner
                .groups
                .get_mut(&(group.clone(), partition))
                .expect("group ensured");
            let was_in_flight = pending.state.is_in_flight();
            state.pending.remove(&offset.0);
            state.resolved.insert(offset.0);
            let advanced = state.advance_committed();
            (state.committed, advanced, was_in_flight)
        };
        if let Some(metrics) = &self.metrics {
            metrics.inc(&metrics.consumer_acks);
            if was_in_flight {
                self.gauge_dec(&metrics.consumer_in_flight);
            }
        }
        self.mirror_committed(group, partition, committed, advanced)
            .await;
        self.maybe_compact(&mut inner).await;
        Ok(AckOutcome {
            committed,
            dead_lettered: false,
        })
    }

    pub async fn nack(
        &self,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        delivery_id: u64,
        offset: LogOffset,
        reason: &str,
    ) -> Result<AckOutcome, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        self.check_session(&inner, group, partition, generation)?;
        self.check_not_expired(offset, partition).await?;
        self.sweep_locked(&mut inner, group, partition, self.now_ms())
            .await?;
        let pending = {
            let state = inner
                .groups
                .get(&(group.clone(), partition))
                .expect("group ensured");
            if offset.0 < state.committed.0 || state.resolved.contains(&offset.0) {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_duplicate_acks);
                }
                return Err(CoordinatorError::DuplicateDelivery);
            }
            state.pending.get(&offset.0).copied()
        };
        let pending = match pending {
            Some(pending) if pending.delivery_id == delivery_id && delivery_id != 0 => pending,
            _ => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_invalid_deliveries);
                }
                return Err(CoordinatorError::InvalidDelivery);
            }
        };
        self.touch_activity(&mut inner, group, partition);
        let reason = truncate_reason(reason);
        if let Some(metrics) = &self.metrics {
            metrics.inc(&metrics.consumer_nacks);
        }
        if pending.attempt >= self.config.max_attempts {
            match self
                .deadletter_locked(
                    &mut inner,
                    group,
                    partition,
                    generation,
                    delivery_id,
                    offset,
                    pending.attempt,
                    &reason,
                )
                .await
            {
                Ok(_) => {
                    let committed = inner
                        .groups
                        .get(&(group.clone(), partition))
                        .expect("group ensured")
                        .committed;
                    self.maybe_compact(&mut inner).await;
                    return Ok(AckOutcome {
                        committed,
                        dead_lettered: true,
                    });
                }
                Err(CoordinatorError::DlqWriteFailed) => {
                    self.journal_retry(
                        &mut inner,
                        group,
                        partition,
                        generation,
                        delivery_id,
                        offset,
                        pending.attempt,
                        self.now_ms(),
                        "dead-letter pending",
                    )
                    .await?;
                    return Err(CoordinatorError::DlqWriteFailed);
                }
                Err(error) => return Err(error),
            }
        }
        let delay = retry_delay_ms(&self.config, pending.attempt, delivery_id, offset.0);
        let not_before = self.now_ms().saturating_add(delay);
        self.journal_retry(
            &mut inner,
            group,
            partition,
            generation,
            delivery_id,
            offset,
            pending.attempt,
            not_before,
            &reason,
        )
        .await?;
        self.maybe_compact(&mut inner).await;
        let committed = inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured")
            .committed;
        Ok(AckOutcome {
            committed,
            dead_lettered: false,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn journal_retry(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        delivery_id: u64,
        offset: LogOffset,
        attempt: u32,
        not_before_ms: u64,
        reason: &str,
    ) -> Result<(), CoordinatorError> {
        let mut payload = Vec::new();
        group_payload(
            &mut payload,
            partition,
            generation,
            delivery_id,
            offset,
            group,
        );
        payload.truncate(payload.len() - (2 + group.as_str().len()));
        put_u32(&mut payload, attempt);
        put_u64(&mut payload, not_before_ms);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        put_u16(&mut payload, reason.len() as u16);
        payload.extend_from_slice(reason.as_bytes());
        self.append_entry(inner, encode_frame(KIND_NACK, &payload))
            .await?;
        let mut was_in_flight = false;
        if let Some(state) = inner.groups.get_mut(&(group.clone(), partition)) {
            if let Some(pending) = state.pending.get_mut(&offset.0) {
                was_in_flight = pending.state.is_in_flight();
                pending.delivery_id = 0;
                pending.attempt = attempt;
                pending.state = PendingState::Retry { not_before_ms };
            }
        }
        if was_in_flight {
            if let Some(metrics) = &self.metrics {
                metrics.inc(&metrics.consumer_retry_attempts);
                self.gauge_dec(&metrics.consumer_in_flight);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn deadletter_locked(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        partition: PartitionId,
        generation: u64,
        delivery_id: u64,
        offset: LogOffset,
        attempt: u32,
        reason: &str,
    ) -> Result<bool, CoordinatorError> {
        let record = self.read_at(partition, offset).await?;
        let timestamp_ms = self.now_ms();
        let entry = DeadLetterEntry {
            group: group.clone(),
            partition,
            offset,
            producer_sequence: record.producer_sequence,
            attempt,
            timestamp_ms,
            key: record.key.clone(),
            value: record.value.clone(),
            reason: truncate_reason(reason),
        };
        let inserted = if let Some(hook) = inner.hook.clone() {
            let frame = encode_dlq_frame(&entry);
            if let Err(error) = hook.replicate(ReplicatedFrame::Dlq(frame)).await {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_dlq_failures);
                }
                tracing::warn!(error = %error, group = %group, partition = %partition, offset = %offset, "dead-letter replication failed");
                return Err(CoordinatorError::DlqWriteFailed);
            }
            let mut dlq = self.dlq.lock().await;
            dlq.record_replicated(&entry)
        } else {
            let mut dlq = self.dlq.lock().await;
            match dlq.append(&entry).await {
                Ok(inserted) => inserted,
                Err(error) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.inc(&metrics.consumer_dlq_failures);
                    }
                    tracing::warn!(error = %error, group = %group, partition = %partition, offset = %offset, "dead-letter write failed");
                    return Err(CoordinatorError::DlqWriteFailed);
                }
            }
        };
        let mut payload = Vec::new();
        group_payload(
            &mut payload,
            partition,
            generation,
            delivery_id,
            offset,
            group,
        );
        payload.truncate(payload.len() - (2 + group.as_str().len()));
        put_u32(&mut payload, attempt);
        put_u64(&mut payload, timestamp_ms);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        // DLQ entry is already replicated above (or written locally);
        // the resolution frame must replicate AFTER it so no follower
        // can resolve an offset whose dead-letter it lacks. If this
        // fails, the DLQ entry is orphaned-but-present (safe: at-least-once
        // redelivery resolves it consistently on replay).
        self.append_entry(inner, encode_frame(KIND_DEAD, &payload))
            .await?;
        if inserted {
            if let Some(metrics) = &self.metrics {
                metrics.inc(&metrics.consumer_dlq_writes);
            }
        }
        let (committed, advanced, was_in_flight) = {
            let state = inner
                .groups
                .get_mut(&(group.clone(), partition))
                .expect("group ensured");
            let was_in_flight = state
                .pending
                .get(&offset.0)
                .map(|pending| pending.state.is_in_flight())
                .unwrap_or(false);
            state.pending.remove(&offset.0);
            if offset.0 >= state.committed.0 {
                state.resolved.insert(offset.0);
            }
            let advanced = state.advance_committed();
            let next = offset.inc();
            if next > state.next_offset {
                state.next_offset = next;
            }
            (state.committed, advanced, was_in_flight)
        };
        if was_in_flight {
            if let Some(metrics) = &self.metrics {
                self.gauge_dec(&metrics.consumer_in_flight);
            }
        }
        self.mirror_committed(group, partition, committed, advanced)
            .await;
        Ok(inserted)
    }

    pub async fn expire_due(
        &self,
        group: &GroupId,
        partition: PartitionId,
    ) -> Result<usize, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        self.sweep_locked(&mut inner, group, partition, self.now_ms())
            .await
    }

    async fn sweep_locked(
        &self,
        inner: &mut Inner,
        group: &GroupId,
        partition: PartitionId,
        now_ms: u64,
    ) -> Result<usize, CoordinatorError> {
        let generation = inner
            .groups
            .get(&(group.clone(), partition))
            .map(|state| state.generation)
            .unwrap_or(0);
        let due: Vec<(LogOffset, Pending)> = inner
            .groups
            .get(&(group.clone(), partition))
            .map(|state| {
                state
                    .pending
                    .iter()
                    .filter(|(_, pending)| pending.state.due(now_ms))
                    .map(|(offset, pending)| (LogOffset(*offset), *pending))
                    .collect()
            })
            .unwrap_or_default();
        let mut transitioned = 0usize;
        for (offset, pending) in due {
            let current = inner
                .groups
                .get(&(group.clone(), partition))
                .and_then(|state| state.pending.get(&offset.0).copied());
            let current = match current {
                Some(current) if current.delivery_id == pending.delivery_id => current,
                _ => continue,
            };
            if current.attempt >= self.config.max_attempts {
                match self
                    .deadletter_locked(
                        inner,
                        group,
                        partition,
                        generation,
                        current.delivery_id,
                        offset,
                        current.attempt,
                        "max attempts exceeded",
                    )
                    .await
                {
                    Ok(_) => {
                        transitioned += 1;
                        if current.state.is_in_flight() {
                            if let Some(metrics) = &self.metrics {
                                metrics.inc(&metrics.consumer_expired);
                            }
                        }
                    }
                    Err(CoordinatorError::DlqWriteFailed) => {
                        if current.state.is_in_flight() {
                            self.journal_retry(
                                inner,
                                group,
                                partition,
                                generation,
                                current.delivery_id,
                                offset,
                                current.attempt,
                                now_ms,
                                "dead-letter pending",
                            )
                            .await?;
                            if let Some(metrics) = &self.metrics {
                                metrics.inc(&metrics.consumer_expired);
                            }
                        }
                        transitioned += 1;
                    }
                    Err(error) => return Err(error),
                }
            } else if current.state.is_in_flight() {
                let delay =
                    retry_delay_ms(&self.config, current.attempt, current.delivery_id, offset.0);
                self.journal_retry(
                    inner,
                    group,
                    partition,
                    generation,
                    current.delivery_id,
                    offset,
                    current.attempt,
                    now_ms.saturating_add(delay),
                    "ack timeout",
                )
                .await?;
                if let Some(metrics) = &self.metrics {
                    metrics.inc(&metrics.consumer_expired);
                }
                transitioned += 1;
            }
        }
        Ok(transitioned)
    }

    pub async fn commit_through(
        &self,
        group: &GroupId,
        partition: PartitionId,
        offset: LogOffset,
        visible_end: LogOffset,
    ) -> Result<LogOffset, CoordinatorError> {
        let mut inner = self.inner.lock().await;
        self.ensure_group(&mut inner, group, partition).await?;
        let (committed_before, generation) = {
            let state = inner
                .groups
                .get(&(group.clone(), partition))
                .expect("group ensured");
            (state.committed, state.generation)
        };
        if generation > 0 {
            return Err(CoordinatorError::ReliableManagedGroup);
        }
        if offset < committed_before {
            return Err(CoordinatorError::OffsetRegression {
                committed: committed_before,
                attempted: offset,
            });
        }
        if offset > visible_end {
            return Err(CoordinatorError::BeyondVisible {
                attempted: offset,
                visible: visible_end,
            });
        }
        if offset == committed_before {
            return Ok(committed_before);
        }
        let mut payload = Vec::new();
        put_u32(&mut payload, partition.0);
        put_u64(&mut payload, offset.0);
        put_u16(&mut payload, group.as_str().len() as u16);
        payload.extend_from_slice(group.as_str().as_bytes());
        self.append_entry(&mut inner, encode_frame(KIND_LEGACY_COMMIT, &payload))
            .await?;
        let advanced = {
            let state = inner
                .groups
                .get_mut(&(group.clone(), partition))
                .expect("group ensured");
            let in_flight_removed = state
                .pending
                .iter()
                .filter(|(pending_offset, pending)| {
                    **pending_offset < offset.0 && pending.state.is_in_flight()
                })
                .count();
            state.committed = offset;
            state.advance_committed();
            state.prune_below_committed();
            if let Some(metrics) = &self.metrics {
                let _ =
                    counter_sub_saturating(&metrics.consumer_in_flight, in_flight_removed as u64);
            }
            let final_committed = state.committed;
            offset
                .0
                .saturating_sub(committed_before.0)
                .max(final_committed.0.saturating_sub(committed_before.0))
        };
        let final_committed = inner
            .groups
            .get(&(group.clone(), partition))
            .expect("group ensured")
            .committed;
        self.mirror_committed(group, partition, final_committed, advanced)
            .await;
        self.maybe_compact(&mut inner).await;
        Ok(final_committed)
    }

    async fn maybe_compact(&self, inner: &mut Inner) {
        if inner.hook.is_some() {
            return;
        }
        if self.config.journal_compact_bytes == 0
            || inner.bytes_len <= self.config.journal_compact_bytes
        {
            return;
        }
        if let Err(error) = self.compact(inner).await {
            tracing::warn!(error = %error, "consumer journal compaction failed");
        }
    }

    async fn compact(&self, inner: &mut Inner) -> Result<(), CoordinatorError> {
        let mut entries: Vec<Vec<u8>> = Vec::new();
        let mut meta = Vec::new();
        put_u64(&mut meta, inner.next_delivery_id);
        entries.push(encode_frame(KIND_META, &meta));
        let mut keys: Vec<(GroupId, PartitionId)> = inner.groups.keys().cloned().collect();
        keys.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()).then(a.1.cmp(&b.1)));
        for key in &keys {
            let state = &inner.groups[key];
            let mut payload = Vec::new();
            put_u32(&mut payload, key.1 .0);
            put_u64(&mut payload, state.generation);
            put_u64(&mut payload, state.committed.0);
            put_u64(&mut payload, state.next_offset.0);
            put_u32(&mut payload, state.resolved.len() as u32);
            for offset in &state.resolved {
                put_u64(&mut payload, *offset);
            }
            put_u32(&mut payload, state.pending.len() as u32);
            for (offset, pending) in &state.pending {
                put_u64(&mut payload, *offset);
                put_u32(&mut payload, pending.attempt);
                put_u64(&mut payload, pending.delivery_id);
                match pending.state {
                    PendingState::InFlight { deadline_ms } => {
                        payload.push(0);
                        put_u64(&mut payload, deadline_ms);
                    }
                    PendingState::Retry { not_before_ms } => {
                        payload.push(1);
                        put_u64(&mut payload, not_before_ms);
                    }
                }
            }
            put_u16(&mut payload, key.0.as_str().len() as u16);
            payload.extend_from_slice(key.0.as_str().as_bytes());
            match &state.owner {
                None => payload.push(0),
                Some(owner) => {
                    payload.push(1);
                    put_u16(&mut payload, owner.len() as u16);
                    payload.extend_from_slice(owner.as_bytes());
                }
            }
            entries.push(encode_frame(KIND_SNAPSHOT, &payload));
        }
        let mut membership_groups: Vec<GroupId> = inner.memberships.keys().cloned().collect();
        membership_groups.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        for group in &membership_groups {
            let membership = &inner.memberships[group];
            let partitions: Vec<PartitionId> = membership.partitions.iter().copied().collect();
            for member_id in membership.members.keys() {
                entries.push(encode_frame(
                    KIND_GROUP_JOIN,
                    &Self::group_join_payload(membership.epoch, group, member_id, &partitions),
                ));
            }
        }
        let mut buf = Vec::new();
        for entry in &entries {
            buf.extend_from_slice(entry);
        }
        let tmp_path = self
            .root
            .join(format!("consumer-state.journal.tmp-{}", std::process::id()));
        {
            let mut file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)
                .await?;
            file.write_all(&buf).await?;
            file.sync_all().await?;
        }
        let new_file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&tmp_path)
            .await?;
        tokio::fs::rename(&tmp_path, &inner.path).await?;
        inner.file = Some(new_file);
        inner.bytes_len = buf.len() as u64;
        sync_dir(&self.root).await?;
        Ok(())
    }
}

fn encoded_reliable_size(record: &StoredRecord) -> usize {
    34usize
        .saturating_add(record.key.len())
        .saturating_add(record.value.len())
}

fn record_fits_reliable_frame(record: &StoredRecord, max_response_bytes: usize) -> bool {
    record.key.len() <= u16::MAX as usize && encoded_reliable_size(record) <= max_response_bytes
}

fn compute_range_assignment(
    members: &[String],
    partitions: &[PartitionId],
) -> BTreeMap<String, BTreeSet<PartitionId>> {
    let mut assignment: BTreeMap<String, BTreeSet<PartitionId>> = members
        .iter()
        .map(|member| (member.clone(), BTreeSet::new()))
        .collect();
    if members.is_empty() || partitions.is_empty() {
        return assignment;
    }
    let base = partitions.len() / members.len();
    let remainder = partitions.len() % members.len();
    let mut index = 0usize;
    for (position, member) in members.iter().enumerate() {
        let count = base + usize::from(position < remainder);
        for _ in 0..count {
            if index < partitions.len() {
                assignment
                    .get_mut(member)
                    .expect("member in assignment")
                    .insert(partitions[index]);
                index += 1;
            }
        }
    }
    assignment
}

fn counter_sub_saturating(counter: &AtomicU64, amount: u64) -> u64 {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_sub(amount))
    });
    amount
}
