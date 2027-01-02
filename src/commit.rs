use crate::consumer::VisibilityBoundary;
use crate::reorder::Retired;
use crate::storage::{crc32, LogOffset, PartitionId, StorageError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const JOURNAL_VERSION: u8 = 1;
/// Issue #15: unified journal v2 — entry carries optional producer
/// identity so ONE journal sync makes both the commit and its dedup
/// mapping durable. v1 and v2 entries are distinguished by the version
/// byte at offset 4 and are NEVER reinterpreted across versions.
pub const JOURNAL_VERSION_V2: u8 = 2;
pub const JOURNAL_FILE_NAME: &str = "commit.journal";
const ENTRY_LEN_BYTES: usize = 4;
const ENTRY_FIXED_AFTER_LEN: usize = 1 + 4 + 8 + 4 + 8 + 8;
pub const ENTRY_BYTES: usize = ENTRY_LEN_BYTES + ENTRY_FIXED_AFTER_LEN;
/// v2 layout after the length prefix: version(1) crc(4) flags(1)
/// producer_id(2) producer_seq(8) sequence(8) partition(4) offset(8)
/// visible_end(8) = 44 bytes; total entry = 4 + 44 = 48 bytes.
const V2_AFTER_LEN: usize = 1 + 4 + 1 + 2 + 8 + 8 + 4 + 8 + 8;
pub const ENTRY_BYTES_V2: usize = ENTRY_LEN_BYTES + V2_AFTER_LEN;
/// flags bit 0: producer fields present and valid.
pub const FLAG_HAS_PRODUCER: u8 = 0x01;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitConfig {
    pub max_batch: usize,
    pub max_wait: Duration,
    /// Opt-in bounded adaptation (Issue #14). `false` (the default, and what
    /// struct-literal callers omitting the field get via `..Default::default()`
    /// — note: exhaustive literals must now name it) preserves exact
    /// pre-#14 collect-until-full-or-deadline semantics.
    pub adaptive: bool,
}

impl Default for CommitConfig {
    fn default() -> Self {
        Self {
            max_batch: 64,
            max_wait: Duration::ZERO,
            adaptive: false,
        }
    }
}

impl CommitConfig {
    /// Adaptive behaviour is opt-in (Issue #14): default `false` preserves
    /// the pre-#14 exact semantics for existing callers/tests.
    pub fn policy(&self) -> crate::batching::BatchPolicy {
        crate::batching::BatchPolicy::new(self.max_batch, self.max_wait, self.adaptive)
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        // Bounds (batch 1..=1024, wait <= 10s) are in the &'static messages
        // returned by BatchPolicy::validate.
        self.policy().validate()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalEntry {
    pub sequence: u64,
    pub partition: PartitionId,
    pub offset: LogOffset,
    pub visible_end: LogOffset,
    /// Issue #15: optional producer identity carried in the SAME journal
    /// entry (v2), so the dedup mapping is durable at the same sync
    /// boundary as the commit. `None` encodes v1-compatible semantics
    /// (legacy v1 frames / in-flight without identity).
    pub producer: Option<(u16, u64)>,
}

impl JournalEntry {
    pub fn without_producer(
        sequence: u64,
        partition: PartitionId,
        offset: LogOffset,
        visible_end: LogOffset,
    ) -> Self {
        Self {
            sequence,
            partition,
            offset,
            visible_end,
            producer: None,
        }
    }
}

impl From<&Retired> for JournalEntry {
    fn from(retired: &Retired) -> Self {
        Self {
            sequence: retired.sequence,
            partition: retired.completion.partition,
            offset: LogOffset(retired.completion.visible_end.0.saturating_sub(1)),
            visible_end: retired.completion.visible_end,
            producer: retired.producer,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ack {
    pub sequence: u64,
}

/// Ingress unit for the v2-aware pipeline: a message plus (optionally) the
/// producer identity used for dedup. `None` identity = legacy v1 message.
#[derive(Debug)]
pub struct IngressMessage {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub producer: Option<(u16, u64)>, // (producer_id, producer_seq)
    /// Reply channel for the durable ack (v2 produce only).
    pub resp: Option<tokio::sync::oneshot::Sender<IngressAck>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngressAck {
    pub global_sequence: u64,
    /// 0 committed, 1 duplicate, 2 out-of-order, 3 error
    pub status: u8,
}

#[derive(Debug, Default)]
pub struct DurableVisibility {
    ends: Mutex<HashMap<PartitionId, LogOffset>>,
    watermark: Mutex<Option<u64>>,
}

impl DurableVisibility {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn advance(&self, partition: PartitionId, end: LogOffset) {
        let mut ends = self.ends.lock().unwrap_or_else(|p| p.into_inner());
        let entry = ends.entry(partition).or_insert(LogOffset::ZERO);
        if end > *entry {
            *entry = end;
        }
    }

    pub fn advance_sequence(&self, partition: PartitionId, end: LogOffset, sequence: u64) {
        self.advance(partition, end);
        let mut watermark = self.watermark.lock().unwrap_or_else(|p| p.into_inner());
        *watermark = Some(match *watermark {
            Some(current) => current.max(sequence),
            None => sequence,
        });
    }

    pub fn seed_from_journal(&self, journal: &CommitJournal) {
        for (partition, end) in journal.ends() {
            self.advance(partition, end);
        }
        if let Some(watermark) = journal.watermark() {
            let mut stored = self.watermark.lock().unwrap_or_else(|p| p.into_inner());
            *stored = Some(watermark);
        }
    }

    pub fn watermark(&self) -> Option<u64> {
        *self.watermark.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl VisibilityBoundary for DurableVisibility {
    fn visible_end(&self, partition: PartitionId) -> LogOffset {
        self.ends
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&partition)
            .copied()
            .unwrap_or(LogOffset::ZERO)
    }
}

pub fn encode_entry(entry: &JournalEntry) -> Vec<u8> {
    match entry.producer {
        None => encode_entry_v1(entry),
        Some((pid, pseq)) => encode_entry_v2(entry, pid, pseq),
    }
}

fn encode_entry_v1(entry: &JournalEntry) -> Vec<u8> {
    let mut crc_data = Vec::with_capacity(ENTRY_FIXED_AFTER_LEN - 4);
    crc_data.push(JOURNAL_VERSION);
    crc_data.extend_from_slice(&entry.sequence.to_be_bytes());
    crc_data.extend_from_slice(&entry.partition.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.offset.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.visible_end.0.to_be_bytes());
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(ENTRY_BYTES);
    out.extend_from_slice(&(ENTRY_FIXED_AFTER_LEN as u32).to_be_bytes());
    out.extend_from_slice(&crc_data[..1]);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&crc_data[1..]);
    out
}

fn encode_entry_v2(entry: &JournalEntry, producer_id: u16, producer_seq: u64) -> Vec<u8> {
    // crc_data = version || flags || pid || pseq || sequence || partition
    //            || offset || visible_end  (everything after the crc field)
    let mut crc_data = Vec::with_capacity(V2_AFTER_LEN - 5);
    crc_data.push(JOURNAL_VERSION_V2);
    crc_data.push(FLAG_HAS_PRODUCER);
    crc_data.extend_from_slice(&producer_id.to_be_bytes());
    crc_data.extend_from_slice(&producer_seq.to_be_bytes());
    crc_data.extend_from_slice(&entry.sequence.to_be_bytes());
    crc_data.extend_from_slice(&entry.partition.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.offset.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.visible_end.0.to_be_bytes());
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(ENTRY_BYTES_V2);
    out.extend_from_slice(&(V2_AFTER_LEN as u32).to_be_bytes());
    out.push(JOURNAL_VERSION_V2);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&crc_data[1..]);
    out
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct JournalRecovery {
    pub entries_recovered: u64,
    pub torn_tail_truncated_bytes: u64,
    /// Issue #15: v1 entries seen, v2 entries seen, dedup mappings rebuilt.
    pub v1_entries: u64,
    pub v2_entries: u64,
    pub dedup_mappings_rebuilt: u64,
}

pub struct CommitJournal {
    path: PathBuf,
    file: Option<File>,
    watermark: Option<u64>,
    ends: HashMap<PartitionId, LogOffset>,
    entry_count: u64,
    recovery: JournalRecovery,
    /// Issue #15: dedup mappings rebuilt from v2 entries during recovery,
    /// and producer mappings appended with each successful sync since
    /// open. Consumed by the dispatcher to seed `DedupStore` so the
    /// separate dedup file sync leaves the ack critical path.
    pub dedup_mappings: Vec<((u16, u64), u64)>,
    pub sequence_offsets: Vec<(u64, u64)>,
    fail_next_write: bool,
    fail_next_sync: bool,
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

impl CommitJournal {
    pub async fn open(root: &Path) -> Result<Self, StorageError> {
        tokio::fs::create_dir_all(root).await?;
        let path = root.join(JOURNAL_FILE_NAME);
        let existed = path.exists();
        let mut journal = Self {
            path: path.clone(),
            file: None,
            watermark: None,
            ends: HashMap::new(),
            entry_count: 0,
            recovery: JournalRecovery::default(),
            dedup_mappings: Vec::new(),
            sequence_offsets: Vec::new(),
            fail_next_write: false,
            fail_next_sync: false,
        };
        if !existed {
            File::create(&path).await?;
            if let Some(parent) = path.parent() {
                sync_dir(parent).await?;
            }
            journal.file = Some(
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await?,
            );
            return Ok(journal);
        }
        let file_len = tokio::fs::metadata(&path).await?.len();
        let mut file = File::open(&path).await?;
        let mut offset: u64 = 0;
        let mut expected_sequence: Option<u64> = None;
        let mut torn: Option<u64> = None;
        loop {
            let remaining = file_len - offset;
            if remaining == 0 {
                break;
            }
            // Length prefix first (Issue #15): v1 entries are 37 bytes,
            // v2 entries 48. A torn tail shorter than the smallest entry
            // is truncated; anything else dispatches strictly by version.
            if remaining < ENTRY_BYTES as u64 {
                torn = Some(offset);
                break;
            }
            let mut len_buf = [0u8; 4];
            let mut filled = 0;
            while filled < 4 {
                match file.read(&mut len_buf[filled..]).await {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            if filled < 4 {
                torn = Some(offset);
                break;
            }
            let entry_len = u32::from_be_bytes(len_buf) as usize;
            let entry_total = match entry_len {
                x if x == ENTRY_FIXED_AFTER_LEN => ENTRY_BYTES,
                x if x == V2_AFTER_LEN => ENTRY_BYTES_V2,
                _ => {
                    // Damaged length prefix (CodeRabbit #23): the torn-tail
                    // allowance must match the entry's OWN version size, or a
                    // complete 37B v1 entry + <=11B fragment would be silently
                    // dropped as one tail. Read byte 4 (the version; present
                    // since remaining >= ENTRY_BYTES > 5) and only truncate
                    // when the whole remainder fits that version's entry.
                    let mut ver_buf = [0u8; 5];
                    let mut got = 0;
                    while got < 5 {
                        match file.read(&mut ver_buf[got..]).await {
                            Ok(0) => break,
                            Ok(n) => got += n,
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(e) => return Err(e.into()),
                        }
                    }
                    let limit = if got == 5 && ver_buf[4] == JOURNAL_VERSION_V2 {
                        ENTRY_BYTES_V2 as u64
                    } else {
                        ENTRY_BYTES as u64
                    };
                    if remaining <= limit {
                        torn = Some(offset);
                        break;
                    }
                    return Err(StorageError::Corruption {
                        path: path.clone(),
                        byte_offset: offset,
                        reason: "journal entry length invalid",
                    });
                }
            };
            if (remaining as usize) < entry_total {
                torn = Some(offset);
                break;
            }
            let is_final = offset + entry_total as u64 >= file_len;
            let mut buf = vec![0u8; entry_total];
            buf[..4].copy_from_slice(&len_buf);
            let mut filled = 4;
            while filled < buf.len() {
                match file.read(&mut buf[filled..]).await {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            if filled < buf.len() {
                torn = Some(offset);
                break;
            }
            let version = buf[4];
            // Length/version agreement BEFORE any slicing (CodeRabbit #23):
            // a damaged version byte must never size the buffer for one
            // version and slice it as the other (panic). Mismatch on the
            // final entry truncates; otherwise corruption.
            let version_len_ok = match version {
                JOURNAL_VERSION => entry_len == ENTRY_FIXED_AFTER_LEN && buf.len() == ENTRY_BYTES,
                JOURNAL_VERSION_V2 => entry_len == V2_AFTER_LEN && buf.len() == ENTRY_BYTES_V2,
                _ => true, // unknown version handled below (truncate/corruption)
            };
            if !version_len_ok {
                if is_final {
                    torn = Some(offset);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal entry version/length mismatch",
                });
            }
            let stored_crc = u32::from_be_bytes(buf[5..9].try_into().unwrap());
            let (entry, is_v2) = match version {
                JOURNAL_VERSION => {
                    let mut crc_data = Vec::with_capacity(ENTRY_FIXED_AFTER_LEN - 4);
                    crc_data.push(version);
                    crc_data.extend_from_slice(&buf[9..ENTRY_BYTES]);
                    if crc32(&crc_data) != stored_crc {
                        if is_final {
                            torn = Some(offset);
                            break;
                        }
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "journal crc32 mismatch",
                        });
                    }
                    if entry_len != ENTRY_FIXED_AFTER_LEN {
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "v1 journal entry length invalid",
                        });
                    }
                    (
                        JournalEntry {
                            sequence: u64::from_be_bytes(buf[9..17].try_into().unwrap()),
                            partition: PartitionId(u32::from_be_bytes(
                                buf[17..21].try_into().unwrap(),
                            )),
                            offset: LogOffset(u64::from_be_bytes(buf[21..29].try_into().unwrap())),
                            visible_end: LogOffset(u64::from_be_bytes(
                                buf[29..37].try_into().unwrap(),
                            )),
                            producer: None,
                        },
                        false,
                    )
                }
                JOURNAL_VERSION_V2 => {
                    let mut crc_data = Vec::with_capacity(V2_AFTER_LEN - 5);
                    crc_data.push(version);
                    crc_data.extend_from_slice(&buf[9..ENTRY_BYTES_V2]);
                    if crc32(&crc_data) != stored_crc {
                        if is_final {
                            torn = Some(offset);
                            break;
                        }
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "journal v2 crc32 mismatch",
                        });
                    }
                    if entry_len != V2_AFTER_LEN {
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "v2 journal entry length invalid",
                        });
                    }
                    let flags = buf[9];
                    // Accept ONLY 0 or FLAG_HAS_PRODUCER (CodeRabbit #23):
                    // unknown bits are corruption, even with a valid CRC.
                    if flags != 0 && flags != FLAG_HAS_PRODUCER {
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "v2 journal entry flags invalid",
                        });
                    }
                    let producer = if flags & FLAG_HAS_PRODUCER != 0 {
                        Some((
                            u16::from_be_bytes(buf[10..12].try_into().unwrap()),
                            u64::from_be_bytes(buf[12..20].try_into().unwrap()),
                        ))
                    } else if flags == 0 {
                        None
                    } else {
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: offset,
                            reason: "v2 journal entry flags invalid",
                        });
                    };
                    (
                        JournalEntry {
                            sequence: u64::from_be_bytes(buf[20..28].try_into().unwrap()),
                            partition: PartitionId(u32::from_be_bytes(
                                buf[28..32].try_into().unwrap(),
                            )),
                            offset: LogOffset(u64::from_be_bytes(buf[32..40].try_into().unwrap())),
                            visible_end: LogOffset(u64::from_be_bytes(
                                buf[40..48].try_into().unwrap(),
                            )),
                            producer,
                        },
                        true,
                    )
                }
                other => {
                    if is_final {
                        torn = Some(offset);
                        break;
                    }
                    return Err(StorageError::UnsupportedVersion {
                        path: path.clone(),
                        byte_offset: offset,
                        found: other,
                    });
                }
            };
            if entry.visible_end != entry.offset.inc() {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal visible_end inconsistent with offset",
                });
            }
            if let Some(expected) = expected_sequence {
                if entry.sequence != expected {
                    return Err(StorageError::Corruption {
                        path: path.clone(),
                        byte_offset: offset,
                        reason: "journal sequences are not contiguous",
                    });
                }
            }
            let previous_end = journal
                .ends
                .get(&entry.partition)
                .copied()
                .unwrap_or(LogOffset::ZERO);
            if entry.offset != previous_end {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal offset inconsistent with partition end",
                });
            }
            expected_sequence = Some(entry.sequence.checked_add(1).ok_or(
                StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal sequence overflow",
                },
            )?);
            journal.watermark = Some(entry.sequence);
            journal
                .sequence_offsets
                .push((entry.sequence, entry.offset.0));
            journal.ends.insert(entry.partition, entry.visible_end);
            journal.entry_count += 1;
            if is_v2 {
                journal.recovery.v2_entries += 1;
                if let Some((pid, pseq)) = entry.producer {
                    journal.dedup_mappings.push(((pid, pseq), entry.sequence));
                    journal.recovery.dedup_mappings_rebuilt += 1;
                }
            } else {
                journal.recovery.v1_entries += 1;
            }
            offset += entry_total as u64;
        }
        journal.recovery.entries_recovered = journal.entry_count;
        if let Some(valid_end) = torn {
            journal.recovery.torn_tail_truncated_bytes = file_len - valid_end;
            tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?
                .set_len(valid_end)
                .await?;
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?;
            file.sync_all().await?;
        }
        journal.file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .await?,
        );
        Ok(journal)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn watermark(&self) -> Option<u64> {
        self.watermark
    }

    pub fn visible_end(&self, partition: PartitionId) -> LogOffset {
        self.ends
            .get(&partition)
            .copied()
            .unwrap_or(LogOffset::ZERO)
    }

    pub fn ends(&self) -> Vec<(PartitionId, LogOffset)> {
        self.ends.iter().map(|(p, e)| (*p, *e)).collect()
    }

    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub fn recovery(&self) -> JournalRecovery {
        self.recovery
    }

    #[doc(hidden)]
    pub fn fail_next_write(&mut self) {
        self.fail_next_write = true;
    }

    #[doc(hidden)]
    pub fn fail_next_sync(&mut self) {
        self.fail_next_sync = true;
    }

    pub async fn append_batch(&mut self, entries: &[JournalEntry]) -> Result<(), StorageError> {
        self.append_batch_timed(entries).await.map(|_| ())
    }

    /// Like `append_batch`, but returns (write_ns, sync_ns) so callers can
    /// sample append vs fsync separately (Issue #15 metrics split).
    pub async fn append_batch_timed(
        &mut self,
        entries: &[JournalEntry],
    ) -> Result<(Duration, Duration), StorageError> {
        if entries.is_empty() {
            return Ok((Duration::ZERO, Duration::ZERO));
        }
        let mut expected = match self.watermark {
            None => entries[0].sequence,
            Some(current) => current
                .checked_add(1)
                .ok_or(StorageError::SequenceExhausted)?,
        };
        let mut simulated_ends = self.ends.clone();
        for entry in entries {
            if entry.sequence != expected {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append sequence is not contiguous",
                });
            }
            if entry.visible_end != entry.offset.inc() {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append visible_end inconsistent with offset",
                });
            }
            let previous_end = simulated_ends
                .get(&entry.partition)
                .copied()
                .unwrap_or(LogOffset::ZERO);
            if entry.offset != previous_end {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append offset inconsistent with partition end",
                });
            }
            simulated_ends.insert(entry.partition, entry.visible_end);
            expected = entry
                .sequence
                .checked_add(1)
                .ok_or(StorageError::SequenceExhausted)?;
        }
        let mut bytes = Vec::with_capacity(entries.len() * ENTRY_BYTES_V2);
        for entry in entries {
            bytes.extend_from_slice(&encode_entry(entry));
        }
        let file = self.file.as_mut().unwrap();
        let write_t0 = tokio::time::Instant::now();
        if self.fail_next_write {
            self.fail_next_write = false;
            let half = bytes.len() / 2;
            let _ = file.write_all(&bytes[..half]).await;
            return Err(StorageError::Io(std::io::Error::other(
                "injected journal write failure",
            )));
        }
        file.write_all(&bytes).await?;
        let write_ns = write_t0.elapsed();
        let sync_t0 = tokio::time::Instant::now();
        if self.fail_next_sync {
            self.fail_next_sync = false;
            return Err(StorageError::Io(std::io::Error::other(
                "injected journal sync failure",
            )));
        }
        file.sync_all().await?;
        let sync_ns = sync_t0.elapsed();
        for entry in entries {
            self.sequence_offsets.push((entry.sequence, entry.offset.0));
            self.ends.insert(entry.partition, entry.visible_end);
            self.watermark = Some(entry.sequence);
            self.entry_count += 1;
            if let Some((pid, pseq)) = entry.producer {
                self.dedup_mappings.push(((pid, pseq), entry.sequence));
            }
        }
        Ok((write_ns, sync_ns))
    }
}
