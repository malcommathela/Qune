use qune::consumer::{load_committed, GroupId, GroupReader, InMemoryVisibility};
use qune::consumer_coordinator::{
    ConsumerConfig, ConsumerCoordinator, CoordinatorError, ManualClock,
};
use qune::storage::{LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "qune-coordinator-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn segment_config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

fn consumer_config() -> ConsumerConfig {
    ConsumerConfig {
        ack_timeout_ms: 1000,
        max_attempts: 3,
        initial_retry_delay_ms: 100,
        max_retry_delay_ms: 1000,
        max_in_flight: 16,
        journal_compact_bytes: 1 << 20,
        member_lease_ms: 10_000,
    }
}

async fn seed(
    root: &Path,
    partition: PartitionId,
    count: u64,
    seq_start: u64,
) -> Arc<InMemoryVisibility> {
    let visibility = Arc::new(InMemoryVisibility::new());
    let mut log = SegmentedLog::open(root, partition, segment_config())
        .await
        .unwrap();
    for i in 0..count {
        log.append(
            seq_start + i,
            format!("key-{i}").as_bytes(),
            format!("value-{i}").as_bytes(),
        )
        .await
        .unwrap();
    }
    drop(log);
    visibility.advance(partition, LogOffset(count));
    visibility
}

async fn open(
    root: &Path,
    visibility: Arc<InMemoryVisibility>,
    config: ConsumerConfig,
    clock: Arc<ManualClock>,
) -> ConsumerCoordinator {
    ConsumerCoordinator::open(root, segment_config(), visibility, config, clock, None)
        .await
        .unwrap()
}

fn group(name: &str) -> GroupId {
    GroupId::new(name).unwrap()
}

#[tokio::test]
async fn crash_before_ack_redelivers_and_after_ack_does_not() {
    let root = temp_root("crash-ack");
    let partition = PartitionId(0);
    let visibility = seed(&root, partition, 2, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility.clone(), consumer_config(), clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 10)
        .await
        .unwrap();
    assert_eq!(delivered.len(), 2);
    coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap();
    drop(coordinator);

    let restarted = open(&root, visibility, consumer_config(), clock).await;
    let joined = restarted.join(&group("g"), partition).await.unwrap();
    assert_eq!(joined.committed, LogOffset(1));
    let redelivered = restarted
        .fetch(&group("g"), partition, joined.generation, 10)
        .await
        .unwrap();
    assert_eq!(redelivered.len(), 1);
    assert_eq!(redelivered[0].offset, LogOffset(1));
    assert_eq!(redelivered[0].attempt, 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn out_of_order_acks_never_pass_unacked_record() {
    let root = temp_root("out-of-order");
    let partition = PartitionId(1);
    let visibility = seed(&root, partition, 3, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 10)
        .await
        .unwrap();
    let outcome = coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[2].delivery_id,
            delivered[2].offset,
        )
        .await
        .unwrap();
    assert_eq!(outcome.committed, LogOffset::ZERO);
    let outcome = coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap();
    assert_eq!(outcome.committed, LogOffset(1));
    let outcome = coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[1].delivery_id,
            delivered[1].offset,
        )
        .await
        .unwrap();
    assert_eq!(outcome.committed, LogOffset(3));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn nack_backoff_then_redelivery_and_timeout_expiry() {
    let root = temp_root("nack-timeout");
    let partition = PartitionId(2);
    let visibility = seed(&root, partition, 2, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "transient failure",
        )
        .await
        .unwrap();
    let before_due = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert_eq!(before_due.len(), 1);
    assert_eq!(before_due[0].offset, LogOffset(1));
    clock.advance(200);
    let retried = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].offset, LogOffset(0));
    assert_eq!(retried[0].attempt, 2);
    assert_ne!(retried[0].delivery_id, delivered[0].delivery_id);

    let stale = coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap_err();
    assert!(matches!(stale, CoordinatorError::InvalidDelivery));

    clock.advance(1001);
    coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    clock.advance(500);
    let after_timeout = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    let expired_redelivery: Vec<_> = after_timeout
        .into_iter()
        .filter(|record| record.offset == LogOffset(0))
        .collect();
    assert_eq!(expired_redelivery.len(), 1);
    assert_eq!(expired_redelivery[0].attempt, 3);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn takeover_fences_old_session() {
    let root = temp_root("fencing");
    let partition = PartitionId(3);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock).await;
    let first = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, first.generation, 1)
        .await
        .unwrap();
    let second = coordinator.join(&group("g"), partition).await.unwrap();
    assert!(second.generation > first.generation);
    let stale_ack = coordinator
        .ack(
            &group("g"),
            partition,
            first.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_ack, CoordinatorError::StaleSession));
    let stale_fetch = coordinator
        .fetch(&group("g"), partition, first.generation, 1)
        .await
        .unwrap_err();
    assert!(matches!(stale_fetch, CoordinatorError::StaleSession));
    let redelivered = coordinator
        .fetch(&group("g"), partition, second.generation, 1)
        .await
        .unwrap();
    assert_eq!(redelivered[0].attempt, 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn max_attempts_durably_dead_letters_and_advances() {
    let root = temp_root("dlq");
    let partition = PartitionId(4);
    let visibility = seed(&root, partition, 2, 10).await;
    let clock = Arc::new(ManualClock::new(50));
    let config = ConsumerConfig {
        max_attempts: 2,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility.clone(), config, clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let mut delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "boom",
        )
        .await
        .unwrap();
    clock.advance(500);
    delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert_eq!(delivered[0].attempt, 2);
    let outcome = coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "still broken",
        )
        .await
        .unwrap();
    assert!(outcome.dead_lettered);
    assert_eq!(outcome.committed, LogOffset(1));
    let entries = coordinator.dead_letters().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].offset, LogOffset(0));
    assert_eq!(entries[0].producer_sequence, 10);
    assert_eq!(entries[0].attempt, 2);
    assert_eq!(entries[0].key, b"key-0");
    assert_eq!(entries[0].value, b"value-0");
    assert_eq!(entries[0].reason, "still broken");
    assert_eq!(entries[0].timestamp_ms, 550);
    drop(coordinator);

    let restarted = open(&root, visibility, config, clock).await;
    assert_eq!(restarted.dead_letters().await.len(), 1);
    assert_eq!(
        restarted
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset(1)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn dlq_write_failure_leaves_record_pending() {
    let root = temp_root("dlq-failure");
    let partition = PartitionId(5);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        max_attempts: 1,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility, config, clock).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator.set_dlq_write_failure(true).await;
    let failed = coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "poison",
        )
        .await
        .unwrap_err();
    assert!(matches!(failed, CoordinatorError::DlqWriteFailed));
    assert!(coordinator.dead_letters().await.is_empty());
    assert_eq!(
        coordinator
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset::ZERO
    );
    let blocked = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert!(
        blocked.is_empty(),
        "exhausted record must not be redelivered past max attempts"
    );
    coordinator.set_dlq_write_failure(false).await;
    let retried = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert!(retried.is_empty());
    assert_eq!(coordinator.dead_letters().await.len(), 1);
    assert_eq!(
        coordinator
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset(1)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn crash_between_dlq_and_journal_reconciles_without_duplicate() {
    let root = temp_root("dlq-crash-window");
    let partition = PartitionId(6);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        max_attempts: 1,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility.clone(), config, clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "poison",
        )
        .await
        .unwrap();
    assert_eq!(coordinator.dead_letters().await.len(), 1);
    drop(coordinator);

    let journal_path = root.join("consumer-state.journal");
    let bytes = tokio::fs::read(&journal_path).await.unwrap();
    let mut pos = 0usize;
    let mut last_start = 0usize;
    while pos < bytes.len() {
        let entry_len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        last_start = pos;
        pos += 4 + entry_len;
    }
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&journal_path)
        .await
        .unwrap();
    file.set_len(last_start as u64).await.unwrap();
    file.sync_all().await.unwrap();
    drop(file);
    let mirror = root
        .join("offsets")
        .join("g")
        .join("partition-000006.offset");
    let _ = tokio::fs::remove_file(&mirror).await;

    let restarted = open(&root, visibility, config, clock).await;
    assert_eq!(restarted.dead_letters().await.len(), 1);
    assert_eq!(
        restarted
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset(1)
    );
    let joined = restarted.join(&group("g"), partition).await.unwrap();
    let fetched = restarted
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert!(fetched.is_empty());
    assert_eq!(restarted.dead_letters().await.len(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn concurrent_acks_and_legacy_commits_do_not_regress() {
    let root = temp_root("concurrent");
    let partition = PartitionId(7);
    let visibility = seed(&root, partition, 8, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = Arc::new(open(&root, visibility, consumer_config(), clock).await);
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 8)
        .await
        .unwrap();
    let mut handles = Vec::new();
    for record in delivered {
        let coordinator = coordinator.clone();
        let group = group("g");
        handles.push(tokio::spawn(async move {
            coordinator
                .ack(
                    &group,
                    partition,
                    joined.generation,
                    record.delivery_id,
                    record.offset,
                )
                .await
        }));
    }
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
    assert_eq!(
        coordinator
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset(8)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn restart_preserves_retry_schedule_and_attempts() {
    let root = temp_root("retry-restart");
    let partition = PartitionId(8);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility.clone(), consumer_config(), clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator
        .nack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
            "later",
        )
        .await
        .unwrap();
    drop(coordinator);

    let restarted = open(&root, visibility, consumer_config(), clock.clone()).await;
    let joined = restarted.join(&group("g"), partition).await.unwrap();
    let early = restarted
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert!(early.is_empty());
    clock.advance(500);
    let due = restarted
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].attempt, 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn bounded_in_flight_and_duplicate_ack() {
    let root = temp_root("bounded");
    let partition = PartitionId(9);
    let visibility = seed(&root, partition, 4, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        max_in_flight: 2,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility, config, clock).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let first = coordinator
        .fetch(&group("g"), partition, joined.generation, 10)
        .await
        .unwrap();
    assert_eq!(first.len(), 2);
    let blocked = coordinator
        .fetch(&group("g"), partition, joined.generation, 10)
        .await
        .unwrap();
    assert!(blocked.is_empty());
    coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            first[0].delivery_id,
            first[0].offset,
        )
        .await
        .unwrap();
    let duplicate = coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            first[0].delivery_id,
            first[0].offset,
        )
        .await
        .unwrap_err();
    assert!(matches!(duplicate, CoordinatorError::DuplicateDelivery));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn legacy_commit_through_coordinator_is_visible_to_group_reader() {
    let root = temp_root("legacy-compat");
    let partition = PartitionId(10);
    let visibility = seed(&root, partition, 3, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility.clone(), consumer_config(), clock).await;
    let committed = coordinator
        .commit_through(&group("g"), partition, LogOffset(2), LogOffset(3))
        .await
        .unwrap();
    assert_eq!(committed, LogOffset(2));
    assert_eq!(
        load_committed(&root, &group("g"), partition).await.unwrap(),
        LogOffset(2)
    );
    let regression = coordinator
        .commit_through(&group("g"), partition, LogOffset(1), LogOffset(3))
        .await
        .unwrap_err();
    assert!(matches!(
        regression,
        CoordinatorError::OffsetRegression { .. }
    ));
    drop(coordinator);
    let mut reader = GroupReader::open(&root, group("g"), partition, visibility, segment_config())
        .await
        .unwrap();
    let record = reader.next_record().await.unwrap().unwrap();
    assert_eq!(record.offset, LogOffset(2));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn independent_groups_progress_independently() {
    let root = temp_root("groups");
    let partition = PartitionId(11);
    let visibility = seed(&root, partition, 2, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock).await;
    let joined_a = coordinator.join(&group("a"), partition).await.unwrap();
    let delivered_a = coordinator
        .fetch(&group("a"), partition, joined_a.generation, 10)
        .await
        .unwrap();
    for record in &delivered_a {
        coordinator
            .ack(
                &group("a"),
                partition,
                joined_a.generation,
                record.delivery_id,
                record.offset,
            )
            .await
            .unwrap();
    }
    let joined_b = coordinator.join(&group("b"), partition).await.unwrap();
    let delivered_b = coordinator
        .fetch(&group("b"), partition, joined_b.generation, 10)
        .await
        .unwrap();
    assert_eq!(delivered_b.len(), 2);
    assert_eq!(
        coordinator
            .committed_offset(&group("b"), partition)
            .await
            .unwrap(),
        LogOffset::ZERO
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn torn_tail_truncated_and_corrupt_middle_rejected() {
    let root = temp_root("torn");
    let partition = PartitionId(12);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility.clone(), consumer_config(), clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    drop(coordinator);
    let journal_path = root.join("consumer-state.journal");
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&journal_path)
            .unwrap();
        file.write_all(b"\x00\x00\x00\x40partial").unwrap();
        file.sync_all().unwrap();
    }
    let restarted = open(&root, visibility.clone(), consumer_config(), clock.clone()).await;
    assert_eq!(
        restarted
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset::ZERO
    );
    drop(restarted);

    let mut bytes = tokio::fs::read(&journal_path).await.unwrap();
    bytes[12] ^= 0xFF;
    tokio::fs::write(&journal_path, &bytes).await.unwrap();
    let corrupted = match ConsumerCoordinator::open(
        &root,
        segment_config(),
        visibility,
        consumer_config(),
        clock,
        None,
    )
    .await
    {
        Ok(_) => panic!("expected corrupt journal error"),
        Err(error) => error,
    };
    assert!(matches!(
        corrupted,
        CoordinatorError::Storage(StorageError::Corruption { .. })
    ));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn compaction_preserves_state() {
    let root = temp_root("compaction");
    let partition = PartitionId(13);
    let visibility = seed(&root, partition, 3, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        journal_compact_bytes: 128,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility.clone(), config, clock.clone()).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 3)
        .await
        .unwrap();
    coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[1].delivery_id,
            delivered[1].offset,
        )
        .await
        .unwrap();
    drop(coordinator);
    let restarted = open(&root, visibility, config, clock).await;
    let status = restarted
        .group_status(&group("g"), partition)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.committed, LogOffset::ZERO);
    assert_eq!(status.resolved_ahead, 1);
    assert_eq!(status.pending, 2);
    assert_eq!(status.next_offset, LogOffset(3));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn shutdown_with_inflight_redelivers_after_release() {
    let root = temp_root("shutdown");
    let partition = PartitionId(14);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator
        .release_session(&group("g"), partition, joined.generation)
        .await
        .unwrap();
    let after_release = coordinator
        .fetch(&group("g"), partition, joined.generation, 1)
        .await
        .unwrap_err();
    assert!(matches!(after_release, CoordinatorError::StaleSession));
    let rejoined = coordinator.join(&group("g"), partition).await.unwrap();
    let redelivered = coordinator
        .fetch(&group("g"), partition, rejoined.generation, 1)
        .await
        .unwrap();
    assert_eq!(redelivered[0].offset, delivered[0].offset);
    assert_eq!(redelivered[0].attempt, 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn poison_record_does_not_block_other_partition() {
    let root = temp_root("poison-isolation");
    let visibility = Arc::new(InMemoryVisibility::new());
    for partition_id in [0u32, 1] {
        let partition = PartitionId(partition_id);
        let mut log = SegmentedLog::open(&root, partition, segment_config())
            .await
            .unwrap();
        log.append(
            u64::from(partition_id),
            b"key",
            format!("value-{partition_id}").as_bytes(),
        )
        .await
        .unwrap();
        visibility.advance(partition, LogOffset(1));
    }
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        max_attempts: 1,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility, config, clock).await;
    let joined0 = coordinator.join(&group("g"), PartitionId(0)).await.unwrap();
    let poisoned = coordinator
        .fetch(&group("g"), PartitionId(0), joined0.generation, 1)
        .await
        .unwrap();
    coordinator
        .nack(
            &group("g"),
            PartitionId(0),
            joined0.generation,
            poisoned[0].delivery_id,
            poisoned[0].offset,
            "poison",
        )
        .await
        .unwrap();
    let joined1 = coordinator.join(&group("g"), PartitionId(1)).await.unwrap();
    let healthy = coordinator
        .fetch(&group("g"), PartitionId(1), joined1.generation, 1)
        .await
        .unwrap();
    assert_eq!(healthy.len(), 1);
    coordinator
        .ack(
            &group("g"),
            PartitionId(1),
            joined1.generation,
            healthy[0].delivery_id,
            healthy[0].offset,
        )
        .await
        .unwrap();
    assert_eq!(coordinator.dead_letters().await.len(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn legacy_commit_rejected_for_reliable_managed_group() {
    let root = temp_root("mixed-mode");
    let partition = PartitionId(15);
    let visibility = seed(&root, partition, 2, 0).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open(&root, visibility, consumer_config(), clock).await;
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group("g"), partition, joined.generation, 2)
        .await
        .unwrap();
    coordinator
        .release_session(&group("g"), partition, joined.generation)
        .await
        .unwrap();
    let rejected = coordinator
        .commit_through(&group("g"), partition, LogOffset(2), LogOffset(2))
        .await
        .unwrap_err();
    assert!(matches!(rejected, CoordinatorError::ReliableManagedGroup));
    assert_eq!(
        coordinator
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset::ZERO
    );
    let rejoined = coordinator.join(&group("g"), partition).await.unwrap();
    let redelivered = coordinator
        .fetch(&group("g"), partition, rejoined.generation, 2)
        .await
        .unwrap();
    assert_eq!(redelivered.len(), delivered.len());
    assert!(redelivered.iter().all(|record| record.attempt == 2));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn oversize_record_for_frame_budget_is_dead_lettered_not_delivered() {
    let root = temp_root("frame-budget");
    let partition = PartitionId(16);
    let visibility = Arc::new(InMemoryVisibility::new());
    let big_config = SegmentConfig {
        max_segment_size: 1 << 20,
        max_segment_age: None,
        max_record_size: 1 << 20,
    };
    {
        let mut log = SegmentedLog::open(&root, partition, big_config)
            .await
            .unwrap();
        log.append(0, b"small-key", b"small-value").await.unwrap();
        log.append(1, &vec![b'k'; 70_000], b"big-key-value")
            .await
            .unwrap();
    }
    visibility.advance(partition, LogOffset(2));
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = ConsumerCoordinator::open(
        &root,
        big_config,
        visibility,
        consumer_config(),
        clock,
        None,
    )
    .await
    .unwrap();
    let joined = coordinator.join(&group("g"), partition).await.unwrap();
    let delivered = coordinator
        .fetch_bounded(&group("g"), partition, joined.generation, 10, 1024)
        .await
        .unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].offset, LogOffset(0));
    coordinator
        .ack(
            &group("g"),
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap();
    let second = coordinator
        .fetch_bounded(&group("g"), partition, joined.generation, 10, 1024)
        .await
        .unwrap();
    assert!(second.is_empty());
    let entries = coordinator.dead_letters().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].offset, LogOffset(1));
    assert_eq!(entries[0].key.len(), 70_000);
    assert_eq!(
        coordinator
            .committed_offset(&group("g"), partition)
            .await
            .unwrap(),
        LogOffset(2)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn join_heartbeat_timestamp_survives_reopen_for_lease_expiry() {
    use qune::consumer_coordinator::MemberId;
    let root = temp_root("lease-reopen");
    let partition = PartitionId(0);
    let visibility = seed(&root, partition, 1, 0).await;
    let clock = Arc::new(ManualClock::new(1000));
    let config = ConsumerConfig {
        member_lease_ms: 500,
        ..consumer_config()
    };
    let coordinator = open(&root, visibility.clone(), config, clock.clone()).await;
    let group = group("g-lease");
    let member_a = MemberId::new("member-a").unwrap();
    let member_b = MemberId::new("member-b").unwrap();
    coordinator
        .join_group(&group, &member_a, &[partition])
        .await
        .unwrap();
    let joined_b = coordinator
        .join_group(&group, &member_b, &[partition])
        .await
        .unwrap();
    clock.advance(1001);
    drop(coordinator);
    let reopened = open(&root, visibility, config, clock).await;
    let heartbeat = reopened.heartbeat(&group, &member_b, joined_b.epoch).await;
    assert!(
        matches!(heartbeat, Err(CoordinatorError::StaleSession)),
        "member-a expiry during heartbeat must bump the epoch: {heartbeat:?}"
    );
    let rejoined = reopened
        .join_group(&group, &member_b, &[partition])
        .await
        .unwrap();
    assert!(
        rejoined.owned.iter().any(|(p, _)| *p == partition),
        "member-b must own the partition after member-a lease expiry: {:?}",
        rejoined.owned
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn retry_delay_is_bounded_and_grows() {
    let config = ConsumerConfig {
        initial_retry_delay_ms: 100,
        max_retry_delay_ms: 350,
        ..consumer_config()
    };
    let first = qune::consumer_coordinator::retry_delay_ms(&config, 1, 7, 0);
    let third = qune::consumer_coordinator::retry_delay_ms(&config, 3, 7, 0);
    let tenth = qune::consumer_coordinator::retry_delay_ms(&config, 10, 7, 0);
    assert!((100..=125).contains(&first));
    assert!(third > first);
    assert!(tenth <= 350);
}
