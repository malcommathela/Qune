use crate::cluster::{QuneTypeConfig, ReplRequest, ReplResponse};
use crate::commit::{CommitJournal, DurableVisibility, JournalEntry, JOURNAL_FILE_NAME};
use crate::consumer_coordinator::{ConsumerCoordinator, CONSUMER_JOURNAL_FILE, DEAD_LETTER_FILE};
use crate::storage::{
    sync_parent_dir, LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError,
    SEQUENCE_CHECKPOINT_FILE,
};
use futures_util::StreamExt;
use openraft::entry::EntryPayload;
use openraft::membership::StoredMembership;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::type_config::alias::{LogIdOf, SnapshotOf, StoredMembershipOf};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

const APPLIED_META_FILE: &str = "sm-applied.json";

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AppliedMeta {
    last_log_id: Option<LogIdOf<QuneTypeConfig>>,
    membership: StoredMembershipOf<QuneTypeConfig>,
    consumer_len: u64,
    dlq_len: u64,
}

#[derive(Serialize, Deserialize)]
struct SnapshotBundle {
    last_log_id: Option<LogIdOf<QuneTypeConfig>>,
    last_membership: StoredMembershipOf<QuneTypeConfig>,
    files: Vec<(String, Vec<u8>)>,
}

pub struct SmInner {
    root: PathBuf,
    segment_config: SegmentConfig,
    partition_count: usize,
    logs: HashMap<PartitionId, SegmentedLog>,
    journal: CommitJournal,
    dedup: HashMap<(u16, u64), u64>,
    dedup_offsets: HashMap<u64, u64>,
    watermark: Option<u64>,
    ends: HashMap<PartitionId, LogOffset>,
    applied: Option<LogIdOf<QuneTypeConfig>>,
    membership: StoredMembershipOf<QuneTypeConfig>,
    consumer_file: File,
    consumer_len: u64,
    dlq_file: File,
    dlq_len: u64,
    visibility: Arc<DurableVisibility>,
}

#[derive(Clone)]
pub struct QuneStateMachine {
    inner: Arc<Mutex<SmInner>>,
}

fn io_err(message: &str) -> io::Error {
    io::Error::other(message.to_string())
}

impl SmInner {
    async fn open(
        root: &Path,
        segment_config: SegmentConfig,
        partition_count: usize,
        visibility: Arc<DurableVisibility>,
    ) -> Result<Self, StorageError> {
        tokio::fs::create_dir_all(root).await?;
        let mut journal = CommitJournal::open(root).await?;
        let mut dedup: HashMap<(u16, u64), u64> = HashMap::new();
        for ((pid, pseq), global) in &journal.dedup_mappings {
            dedup.insert((*pid, *pseq), *global);
        }
        let _ = &mut journal;
        let watermark = journal.watermark();
        let mut logs: HashMap<PartitionId, SegmentedLog> = HashMap::new();
        let mut ends: HashMap<PartitionId, LogOffset> = HashMap::new();
        for lane in 0..partition_count {
            let partition = PartitionId(lane as u32);
            let mut log = SegmentedLog::open(root, partition, segment_config).await?;
            log.truncate_to(journal.visible_end(partition)).await?;
            ends.insert(partition, log.end_offset());
            logs.insert(partition, log);
        }
        visibility.seed_from_journal(&journal);
        let (applied, membership, consumer_len, dlq_len) = load_applied_meta(root).await?;
        let dedup_offsets: HashMap<u64, u64> = journal.sequence_offsets.iter().copied().collect();
        let consumer_path = root.join(CONSUMER_JOURNAL_FILE);
        let dlq_path = root.join(DEAD_LETTER_FILE);
        truncate_file_to(&consumer_path, consumer_len).await?;
        truncate_file_to(&dlq_path, dlq_len).await?;
        let consumer_file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&consumer_path)
            .await?;
        let dlq_file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&dlq_path)
            .await?;
        Ok(Self {
            root: root.to_path_buf(),
            segment_config,
            partition_count,
            logs,
            journal,
            dedup,
            dedup_offsets,
            watermark,
            ends,
            applied,
            membership,
            consumer_file,
            consumer_len,
            dlq_file,
            dlq_len,
            visibility,
        })
    }

    async fn persist_applied(&mut self) -> Result<(), io::Error> {
        let meta = AppliedMeta {
            last_log_id: self.applied,
            membership: self.membership.clone(),
            consumer_len: self.consumer_len,
            dlq_len: self.dlq_len,
        };
        let bytes = serde_json::to_vec(&meta).map_err(io::Error::other)?;
        write_atomic(&self.root, APPLIED_META_FILE, &bytes).await
    }

    async fn snapshot_bundle(&mut self) -> Result<SnapshotBundle, io::Error> {
        for log in self.logs.values_mut() {
            log.sync_active().await.map_err(io::Error::other)?;
        }
        let mut files: Vec<(String, Vec<u8>)> = Vec::new();
        files.push((
            JOURNAL_FILE_NAME.to_string(),
            tokio::fs::read(self.root.join(JOURNAL_FILE_NAME))
                .await
                .unwrap_or_default(),
        ));
        files.push((
            CONSUMER_JOURNAL_FILE.to_string(),
            tokio::fs::read(self.root.join(CONSUMER_JOURNAL_FILE))
                .await
                .unwrap_or_default(),
        ));
        files.push((
            DEAD_LETTER_FILE.to_string(),
            tokio::fs::read(self.root.join(DEAD_LETTER_FILE))
                .await
                .unwrap_or_default(),
        ));
        for lane in 0..self.partition_count {
            let partition = PartitionId(lane as u32);
            let dir = partition.path_in(&self.root);
            let checkpoint = dir.join(SEQUENCE_CHECKPOINT_FILE);
            let manifest = dir.join(crate::storage::RETENTION_MANIFEST_FILE);
            if manifest.exists() {
                files.push((
                    format!(
                        "{}/{}",
                        partition.dir_name(),
                        crate::storage::RETENTION_MANIFEST_FILE
                    ),
                    tokio::fs::read(&manifest).await.unwrap_or_default(),
                ));
            }
            if checkpoint.exists() {
                files.push((
                    format!("{}/{}", partition.dir_name(), SEQUENCE_CHECKPOINT_FILE),
                    tokio::fs::read(&checkpoint).await.unwrap_or_default(),
                ));
            }
            let mut entries = tokio::fs::read_dir(&dir).await?;
            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.ends_with(".seg") {
                    files.push((
                        format!("{}/{}", partition.dir_name(), name),
                        tokio::fs::read(&path).await?,
                    ));
                }
            }
        }
        Ok(SnapshotBundle {
            last_log_id: self.applied,
            last_membership: self.membership.clone(),
            files,
        })
    }

    async fn install_bundle(&mut self, bundle: SnapshotBundle) -> Result<(), io::Error> {
        drop(self.logs.drain().collect::<Vec<_>>());
        for lane in 0..self.partition_count {
            let partition = PartitionId(lane as u32);
            let dir = partition.path_in(&self.root);
            if dir.exists() {
                if let Ok(entries) = tokio::fs::read_dir(&dir).await {
                    let mut entries = entries;
                    while let Ok(Some(entry)) = entries.next_entry().await {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if name.ends_with(".seg") {
                            let _ = tokio::fs::remove_file(entry.path()).await;
                        }
                    }
                }
            }
        }
        for (rel, bytes) in &bundle.files {
            let destination = self.root.join(rel);
            if let Some(parent) = destination.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            write_atomic_path(&destination, bytes).await?;
        }
        let bundle_len = |name: &str| {
            bundle
                .files
                .iter()
                .find(|(rel, _)| rel == name)
                .map(|(_, bytes)| bytes.len() as u64)
                .unwrap_or(0)
        };
        let meta = AppliedMeta {
            last_log_id: bundle.last_log_id,
            membership: bundle.last_membership.clone(),
            consumer_len: bundle_len(CONSUMER_JOURNAL_FILE),
            dlq_len: bundle_len(DEAD_LETTER_FILE),
        };
        let meta_bytes = serde_json::to_vec(&meta).map_err(io::Error::other)?;
        write_atomic(&self.root, APPLIED_META_FILE, &meta_bytes).await?;
        let fresh = SmInner::open(
            &self.root.clone(),
            self.segment_config,
            self.partition_count,
            self.visibility.clone(),
        )
        .await
        .map_err(io::Error::other)?;
        *self = fresh;
        self.applied = bundle.last_log_id;
        self.membership = bundle.last_membership.clone();
        self.persist_applied().await?;
        Ok(())
    }
}

async fn load_applied_meta(
    root: &Path,
) -> Result<
    (
        Option<LogIdOf<QuneTypeConfig>>,
        StoredMembershipOf<QuneTypeConfig>,
        u64,
        u64,
    ),
    StorageError,
> {
    let path = root.join(APPLIED_META_FILE);
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let meta: AppliedMeta = serde_json::from_slice(&bytes)
                .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            Ok((
                meta.last_log_id,
                meta.membership,
                meta.consumer_len,
                meta.dlq_len,
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok((None, initial_membership(), 0, 0)),
        Err(e) => Err(e.into()),
    }
}

fn initial_membership() -> StoredMembershipOf<QuneTypeConfig> {
    StoredMembership::new(
        None,
        openraft::impls::Membership::new(vec![], BTreeMap::new()).unwrap_or_default(),
    )
}

async fn truncate_file_to(path: &Path, len: u64) -> Result<(), io::Error> {
    if !path.exists() {
        let created = File::create(path).await?;
        created.sync_all().await?;
        drop(created);
        if let Some(parent) = path.parent() {
            sync_parent_dir(parent)
                .await
                .map_err(|e| io::Error::other(e.to_string()))?;
        }
        return Ok(());
    }
    let current = tokio::fs::metadata(path).await?.len();
    if current != len {
        let file = tokio::fs::OpenOptions::new().write(true).open(path).await?;
        file.set_len(len).await?;
        file.sync_all().await?;
    }
    Ok(())
}

async fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), io::Error> {
    write_atomic_path(&dir.join(name), bytes).await
}

async fn write_atomic_path(path: &Path, bytes: &[u8]) -> Result<(), io::Error> {
    let dir = path.parent().expect("path has parent");
    tokio::fs::create_dir_all(dir).await?;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let tmp = dir.join(format!(
        ".tmp-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .await?;
        file.write_all(bytes).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp, path).await?;
    sync_parent_dir(dir)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?;
    Ok(())
}

use std::sync::atomic::{AtomicU64, Ordering};

impl QuneStateMachine {
    pub async fn open(
        root: &Path,
        segment_config: SegmentConfig,
        partition_count: usize,
        visibility: Arc<DurableVisibility>,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            inner: Arc::new(Mutex::new(
                SmInner::open(root, segment_config, partition_count, visibility).await?,
            )),
        })
    }

    pub async fn replicated_visible_end(&self, partition: PartitionId) -> u64 {
        let inner = self.inner.lock().await;
        inner.ends.get(&partition).map(|end| end.0).unwrap_or(0)
    }

    pub async fn applied_watermark(&self) -> Option<u64> {
        self.inner.lock().await.watermark
    }
}

pub struct QuneSnapshotBuilder {
    inner: Arc<Mutex<SmInner>>,
}

impl RaftSnapshotBuilder<QuneTypeConfig> for QuneSnapshotBuilder {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<QuneTypeConfig, Vec<u8>>, io::Error> {
        let mut inner = self.inner.lock().await;
        let bundle = inner.snapshot_bundle().await?;
        let meta = SnapshotMeta {
            last_log_id: bundle.last_log_id,
            last_membership: bundle.last_membership.clone(),
        };
        let data = serde_json::to_vec(&bundle).map_err(io::Error::other)?;
        Ok(Snapshot {
            meta,
            snapshot: data,
        })
    }
}

impl RaftStateMachine<QuneTypeConfig> for QuneStateMachine {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = QuneSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<QuneTypeConfig>>,
            StoredMembershipOf<QuneTypeConfig>,
        ),
        io::Error,
    > {
        let inner = self.inner.lock().await;
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<
                Item = Result<openraft::storage::EntryResponder<QuneTypeConfig>, io::Error>,
            > + Unpin
            + Send,
    {
        let mut stream = entries;
        let mut items = Vec::new();
        while let Some(item) = stream.next().await {
            items.push(item?);
        }
        let mut inner = self.inner.lock().await;
        enum PendingResponse {
            Produce {
                sequence: u64,
                offset: u64,
                duplicate: bool,
            },
            Ok,
        }
        let mut journal_entries: Vec<JournalEntry> = Vec::new();
        let mut responses: Vec<(
            Option<openraft::storage::ApplyResponder<QuneTypeConfig>>,
            PendingResponse,
        )> = Vec::new();
        let mut touched: Vec<PartitionId> = Vec::new();
        let mut consumer_touched = false;
        let mut dlq_touched = false;
        for (entry, responder) in items {
            let log_id = entry.log_id;
            let response = match entry.payload {
                EntryPayload::Blank => PendingResponse::Ok,
                EntryPayload::Membership(membership) => {
                    inner.membership = StoredMembership::new(Some(log_id), membership);
                    PendingResponse::Ok
                }
                EntryPayload::Normal(ReplRequest::Produce {
                    partition: partition_id,
                    key,
                    value,
                    producer,
                }) => {
                    let partition = PartitionId(partition_id);
                    if let Some((pid, pseq)) = producer {
                        if let Some(existing) = inner.dedup.get(&(pid, pseq)).copied() {
                            let offset = inner
                                .dedup_offsets
                                .get(&existing)
                                .copied()
                                .unwrap_or_else(|| {
                                    inner
                                        .ends
                                        .get(&partition)
                                        .map(|e| e.0.saturating_sub(1))
                                        .unwrap_or(0)
                                });
                            inner.applied = Some(log_id);
                            responses.push((
                                responder,
                                PendingResponse::Produce {
                                    sequence: existing,
                                    offset,
                                    duplicate: true,
                                },
                            ));
                            continue;
                        }
                    }
                    let sequence = match inner.watermark {
                        None => 0,
                        Some(current) => current
                            .checked_add(1)
                            .ok_or_else(|| io_err("global sequence exhausted"))?,
                    };
                    let journal_end = inner.ends.get(&partition).map(|e| e.0).unwrap_or(0);
                    let offset = inner
                        .logs
                        .get(&partition)
                        .map(|log| log.end_offset())
                        .ok_or_else(|| io_err("state machine partition not opened"))?;
                    if offset.0 == journal_end {
                        inner
                            .logs
                            .get_mut(&partition)
                            .expect("partition opened above")
                            .append(sequence, &key, &value)
                            .await
                            .map_err(io::Error::other)?;
                    } else {
                        return Err(io_err("state machine segment diverged from journal end"));
                    }
                    if !touched.contains(&partition) {
                        touched.push(partition);
                    }
                    journal_entries.push(JournalEntry {
                        sequence,
                        partition,
                        offset,
                        visible_end: offset.inc(),
                        producer,
                    });
                    inner.watermark = Some(sequence);
                    inner.ends.insert(partition, offset.inc());
                    inner.dedup_offsets.insert(sequence, offset.0);
                    if let Some((pid, pseq)) = producer {
                        inner.dedup.insert((pid, pseq), sequence);
                    }
                    PendingResponse::Produce {
                        sequence,
                        offset: offset.0,
                        duplicate: false,
                    }
                }
                EntryPayload::Normal(ReplRequest::Consumer { frame }) => {
                    inner.consumer_file.write_all(&frame).await?;
                    inner.consumer_len += frame.len() as u64;
                    consumer_touched = true;
                    PendingResponse::Ok
                }
                EntryPayload::Normal(ReplRequest::Dlq { frame }) => {
                    inner.dlq_file.write_all(&frame).await?;
                    inner.dlq_len += frame.len() as u64;
                    dlq_touched = true;
                    PendingResponse::Ok
                }
            };
            inner.applied = Some(log_id);
            responses.push((responder, response));
        }
        for partition in &touched {
            if let Some(log) = inner.logs.get_mut(partition) {
                log.sync_active().await.map_err(io::Error::other)?;
            }
        }
        if consumer_touched {
            inner.consumer_file.sync_all().await?;
        }
        if dlq_touched {
            inner.dlq_file.sync_all().await?;
        }
        if !journal_entries.is_empty() {
            inner
                .journal
                .append_batch(&journal_entries)
                .await
                .map_err(io::Error::other)?;
            for entry in &journal_entries {
                inner.visibility.advance_sequence(
                    entry.partition,
                    entry.visible_end,
                    entry.sequence,
                );
            }
        }
        inner.persist_applied().await?;
        for (responder, response) in responses {
            if let Some(responder) = responder {
                responder.send(match response {
                    PendingResponse::Produce {
                        sequence,
                        offset,
                        duplicate,
                    } => ReplResponse::Produce {
                        sequence,
                        offset,
                        duplicate,
                    },
                    PendingResponse::Ok => ReplResponse::Ok,
                });
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        QuneSnapshotBuilder {
            inner: self.inner.clone(),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &openraft::type_config::alias::SnapshotMetaOf<QuneTypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let bundle: SnapshotBundle = serde_json::from_slice(&snapshot).map_err(io::Error::other)?;
        let _ = meta;
        let mut inner = self.inner.lock().await;
        inner.install_bundle(bundle).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<QuneTypeConfig, Vec<u8>>>, io::Error> {
        let mut inner = self.inner.lock().await;
        if inner.applied.is_none() {
            return Ok(None);
        }
        let bundle = inner.snapshot_bundle().await?;
        let meta = SnapshotMeta {
            last_log_id: bundle.last_log_id,
            last_membership: bundle.last_membership.clone(),
        };
        let data = serde_json::to_vec(&bundle).map_err(io::Error::other)?;
        Ok(Some(Snapshot {
            meta,
            snapshot: data,
        }))
    }
}

pub fn consumer_journal_path(root: &Path) -> PathBuf {
    root.join(CONSUMER_JOURNAL_FILE)
}

pub async fn reopen_coordinator(
    root: &Path,
    segment_config: SegmentConfig,
    visibility: Arc<dyn crate::consumer::VisibilityBoundary>,
    config: crate::consumer_coordinator::ConsumerConfig,
    clock: Arc<dyn crate::consumer_coordinator::Clock>,
) -> Result<Arc<ConsumerCoordinator>, StorageError> {
    Ok(Arc::new(
        ConsumerCoordinator::open(root, segment_config, visibility, config, clock, None)
            .await
            .map_err(|e| match e {
                crate::consumer_coordinator::CoordinatorError::Storage(s) => s,
                other => StorageError::Io(io::Error::other(other.to_string())),
            })?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn snapshot_install_preserves_consumer_and_dlq_lengths() {
        let root = std::env::temp_dir().join(format!("qune-sm-test-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&root).await;
        let visibility = Arc::new(DurableVisibility::new());
        let mut inner = SmInner::open(&root, SegmentConfig::default(), 1, visibility)
            .await
            .unwrap();
        let bundle = SnapshotBundle {
            last_log_id: None,
            last_membership: initial_membership(),
            files: vec![
                (CONSUMER_JOURNAL_FILE.to_string(), vec![7u8; 40]),
                (DEAD_LETTER_FILE.to_string(), vec![9u8; 12]),
            ],
        };
        inner.install_bundle(bundle).await.unwrap();
        assert_eq!(inner.consumer_len, 40);
        assert_eq!(inner.dlq_len, 12);
        assert_eq!(
            tokio::fs::read(root.join(CONSUMER_JOURNAL_FILE))
                .await
                .unwrap()
                .len(),
            40
        );
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
