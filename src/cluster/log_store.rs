use crate::cluster::QuneTypeConfig;
use crate::storage::{crc32, StorageError};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use std::collections::BTreeMap;
use std::io;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

pub const RAFT_LOG_FILE: &str = "raft-log.journal";
pub const RAFT_VOTE_FILE: &str = "raft-vote.json";
pub const RAFT_COMMITTED_FILE: &str = "raft-committed.json";
pub const RAFT_PURGED_FILE: &str = "raft-purged.json";

struct LogInner {
    entries: Vec<EntryOf<QuneTypeConfig>>,
    frame_lens: Vec<usize>,
    purged: Option<LogIdOf<QuneTypeConfig>>,
    vote: Option<VoteOf<QuneTypeConfig>>,
    committed: Option<LogIdOf<QuneTypeConfig>>,
    file: File,
    dir: PathBuf,
}

pub struct FileLogStore {
    inner: Arc<Mutex<LogInner>>,
}

pub struct FileLogReader {
    inner: Arc<Mutex<LogInner>>,
}

fn framed(entry: &EntryOf<QuneTypeConfig>) -> Result<Vec<u8>, io::Error> {
    let json = serde_json::to_vec(entry).map_err(io::Error::other)?;
    let mut out = Vec::with_capacity(8 + json.len());
    out.extend_from_slice(&(json.len() as u32).to_be_bytes());
    out.extend_from_slice(&crc32(&json).to_be_bytes());
    out.extend_from_slice(&json);
    Ok(out)
}

async fn write_atomic_bytes(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), io::Error> {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp = dir.join(format!(
        "{name}.tmp-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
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
    tokio::fs::rename(&tmp, dir.join(name)).await?;
    crate::storage::sync_parent_dir(dir)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?;
    Ok(())
}

async fn read_json_file<T: serde::de::DeserializeOwned>(
    path: &Path,
) -> Result<Option<T>, StorageError> {
    match tokio::fs::read(path).await {
        Ok(bytes) => Ok(Some(
            serde_json::from_slice(&bytes).map_err(|e| StorageError::Io(io::Error::other(e)))?,
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

impl FileLogStore {
    pub async fn open(dir: &Path) -> Result<Self, StorageError> {
        tokio::fs::create_dir_all(dir).await?;
        let path = dir.join(RAFT_LOG_FILE);
        let mut entries: Vec<EntryOf<QuneTypeConfig>> = Vec::new();
        let mut frame_lens: Vec<usize> = Vec::new();
        if path.exists() {
            let bytes = tokio::fs::read(&path).await?;
            let mut pos = 0usize;
            let mut torn: Option<usize> = None;
            while pos < bytes.len() {
                let remaining = bytes.len() - pos;
                if remaining < 8 {
                    torn = Some(pos);
                    break;
                }
                let len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                let total = 8 + len;
                if remaining < total {
                    torn = Some(pos);
                    break;
                }
                let is_final = pos + total >= bytes.len();
                let stored_crc = u32::from_be_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
                let json = &bytes[pos + 8..pos + total];
                let parsed: Result<EntryOf<QuneTypeConfig>, _> = serde_json::from_slice(json);
                match parsed {
                    Ok(entry) if crc32(json) == stored_crc => {
                        entries.push(entry);
                        frame_lens.push(total);
                    }
                    _ => {
                        if is_final {
                            torn = Some(pos);
                            break;
                        }
                        return Err(StorageError::Corruption {
                            path: path.clone(),
                            byte_offset: pos as u64,
                            reason: "raft log corrupt",
                        });
                    }
                }
                pos += total;
            }
            if let Some(valid_end) = torn {
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .await?;
                file.set_len(valid_end as u64).await?;
                file.sync_all().await?;
            }
        } else {
            let created = File::create(&path).await?;
            created.sync_all().await?;
            drop(created);
            crate::storage::sync_parent_dir(dir).await?;
        }
        let file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await?;
        let vote: Option<VoteOf<QuneTypeConfig>> =
            read_json_file(&dir.join(RAFT_VOTE_FILE)).await?;
        let committed: Option<LogIdOf<QuneTypeConfig>> =
            read_json_file(&dir.join(RAFT_COMMITTED_FILE)).await?;
        let purged: Option<LogIdOf<QuneTypeConfig>> =
            read_json_file(&dir.join(RAFT_PURGED_FILE)).await?;
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner {
                entries,
                frame_lens,
                purged,
                vote,
                committed,
                file,
                dir: dir.to_path_buf(),
            })),
        })
    }
}

impl RaftLogStorage<QuneTypeConfig> for FileLogStore {
    type LogReader = FileLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<QuneTypeConfig>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(LogState {
            last_purged_log_id: inner.purged,
            last_log_id: inner
                .entries
                .last()
                .map(|e| e.log_id)
                .or_else(|| inner.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        FileLogReader {
            inner: self.inner.clone(),
        }
    }

    async fn save_vote(&mut self, vote: &VoteOf<QuneTypeConfig>) -> Result<(), io::Error> {
        let dir = {
            let mut inner = self.inner.lock().await;
            inner.vote = Some(*vote);
            inner.dir.clone()
        };
        let bytes = serde_json::to_vec(vote).map_err(io::Error::other)?;
        write_atomic_bytes(&dir, RAFT_VOTE_FILE, &bytes).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<QuneTypeConfig>>,
    ) -> Result<(), io::Error> {
        let dir = {
            let mut inner = self.inner.lock().await;
            inner.committed = committed;
            inner.dir.clone()
        };
        let bytes = serde_json::to_vec(&committed).map_err(io::Error::other)?;
        write_atomic_bytes(&dir, RAFT_COMMITTED_FILE, &bytes).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<QuneTypeConfig>>, io::Error> {
        Ok(self.inner.lock().await.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<QuneTypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<QuneTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<EntryOf<QuneTypeConfig>> = entries.into_iter().collect();
        let mut inner = self.inner.lock().await;
        let mut buf = Vec::new();
        let mut lens = Vec::with_capacity(entries.len());
        for entry in &entries {
            let frame = framed(entry)?;
            lens.push(frame.len());
            buf.extend_from_slice(&frame);
        }
        let result = async {
            inner.file.write_all(&buf).await?;
            inner.file.sync_all().await?;
            Ok::<(), io::Error>(())
        }
        .await;
        match &result {
            Ok(()) => {
                inner.entries.extend(entries);
                inner.frame_lens.extend(lens);
                callback.io_completed(Ok(()));
            }
            Err(e) => {
                callback.io_completed(Err(io::Error::new(e.kind(), e.to_string())));
            }
        }
        result
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<QuneTypeConfig>>,
    ) -> Result<(), io::Error> {
        let mut inner = self.inner.lock().await;
        let keep_index = last_log_id.map(|id| id.index).unwrap_or(0);
        let retained: Vec<usize> = inner
            .entries
            .iter()
            .enumerate()
            .filter(|(_, e)| e.log_id.index <= keep_index)
            .map(|(i, _)| i)
            .collect();
        let keep_len = retained.len();
        inner.entries.truncate(keep_len);
        inner.frame_lens.truncate(keep_len);
        let total: u64 = inner.frame_lens.iter().map(|l| *l as u64).sum();
        inner.file.set_len(total).await?;
        inner.file.sync_all().await?;
        // Keep the write cursor at EOF so later append()s land after
        // the retained prefix (required after purge switched the
        // handle out of OS append mode).
        use tokio::io::AsyncSeekExt;
        inner.file.seek(std::io::SeekFrom::Start(total)).await?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<QuneTypeConfig>) -> Result<(), io::Error> {
        let mut inner = self.inner.lock().await;
        let drop_count = inner
            .entries
            .iter()
            .take_while(|e| e.log_id.index <= log_id.index)
            .count();
        inner.entries.drain(..drop_count);
        inner.frame_lens.drain(..drop_count);
        inner.purged = Some(log_id);
        let mut buf = Vec::new();
        for entry in &inner.entries {
            buf.extend_from_slice(&framed(entry)?);
        }
        // NOTE: the handle was opened with append(true). On Windows a
        // set_len(0)+seek+rewrite through an append-mode handle fails
        // with ERROR_ACCESS_DENIED (os error 5) — every subsequent log
        // write also fails, RaftCore exits, and the node never
        // recovers (observed in Phase 2 snapshot testing at the
        // first purge). Reopen with write(true) (no append) so the
        // file position is honored, truncate, rewrite, sync, and
        // restore append semantics by seeking to EOF for future
        // appends (append() writes via write_all at current pos;
        // with append(true) semantics emulated by explicit EOF seek
        // after every purge/truncate, positions stay correct).
        let path = inner.dir.join(RAFT_LOG_FILE);
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .await?;
        file.set_len(0).await?;
        file.write_all(&buf).await?;
        file.sync_all().await?;
        use tokio::io::AsyncSeekExt;
        file.seek(std::io::SeekFrom::Start(buf.len() as u64))
            .await?;
        inner.file = file;
        let purged_bytes = serde_json::to_vec(&inner.purged).map_err(io::Error::other)?;
        let dir = inner.dir.clone();
        write_atomic_bytes(&dir, RAFT_PURGED_FILE, &purged_bytes).await?;
        Ok(())
    }
}

fn index_in_range(index: u64, start: &std::ops::Bound<u64>, end: &std::ops::Bound<u64>) -> bool {
    use std::ops::Bound;
    let after_start = match start {
        Bound::Included(s) => index >= *s,
        Bound::Excluded(s) => index > *s,
        Bound::Unbounded => true,
    };
    let before_end = match end {
        Bound::Included(e) => index <= *e,
        Bound::Excluded(e) => index < *e,
        Bound::Unbounded => true,
    };
    after_start && before_end
}

impl RaftLogReader<QuneTypeConfig> for FileLogReader {
    async fn try_get_log_entries<RB>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<QuneTypeConfig>>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send,
    {
        let start_bound = match <RB as std::ops::RangeBounds<u64>>::start_bound(&range) {
            std::ops::Bound::Included(v) => std::ops::Bound::Included(*v),
            std::ops::Bound::Excluded(v) => std::ops::Bound::Excluded(*v),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };
        let end_bound = match <RB as std::ops::RangeBounds<u64>>::end_bound(&range) {
            std::ops::Bound::Included(v) => std::ops::Bound::Included(*v),
            std::ops::Bound::Excluded(v) => std::ops::Bound::Excluded(*v),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };
        let inner = self.inner.lock().await;
        Ok(inner
            .entries
            .iter()
            .filter(|e| index_in_range(e.log_id.index, &start_bound, &end_bound))
            .cloned()
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<QuneTypeConfig>>, io::Error> {
        Ok(self.inner.lock().await.vote)
    }
}

pub fn entries_snapshot(
    entries: &[EntryOf<QuneTypeConfig>],
) -> BTreeMap<u64, EntryOf<QuneTypeConfig>> {
    entries
        .iter()
        .map(|e| (e.log_id.index, e.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::vote::RaftLeaderId;

    #[tokio::test]
    async fn purged_log_id_survives_reopen() {
        let dir = std::env::temp_dir().join(format!("qune-log-test-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        let mut store = FileLogStore::open(&dir).await.unwrap();
        let purged = openraft::log_id::LogId {
            leader_id: openraft::impls::leader_id_adv::LeaderId::new(1, 1),
            index: 5,
        };
        store.purge(purged).await.unwrap();
        drop(store);
        let mut reopened = FileLogStore::open(&dir).await.unwrap();
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(purged));
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
