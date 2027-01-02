use qune::storage::{
    crc32, encode_record, LogOffset, LogReader, PartitionId, SegmentConfig, SegmentedLog,
    StorageError,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!("qune-storage-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn small_config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 512,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

#[test]
fn crc32_known_vector() {
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    assert_eq!(crc32(b""), 0);
}

#[test]
fn record_encoding_roundtrip_header() {
    let encoded = encode_record(42, b"key", b"value").unwrap();
    assert_eq!(encoded.len(), 25 + 8);
    assert_eq!(u32::from_be_bytes(encoded[..4].try_into().unwrap()), 21 + 8);
    assert_eq!(encoded[4], 1);
    assert_eq!(u64::from_be_bytes(encoded[9..17].try_into().unwrap()), 42);
    assert!(encode_record(1, b"", b"v").is_err());
}

#[tokio::test]
async fn append_and_sequential_read() {
    let root = temp_root("append-read");
    let partition = PartitionId(3);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        let pos = log.append(10, b"alpha", b"one").await.unwrap();
        assert_eq!(pos.offset, LogOffset(0));
        log.append(11, b"beta", b"two").await.unwrap();
        log.append(12, b"alpha", b"three").await.unwrap();
        assert_eq!(log.end_offset(), LogOffset(3));
    }
    let mut reader = LogReader::open(&root, partition, config, LogOffset::ZERO)
        .await
        .unwrap();
    let mut got = Vec::new();
    while let Some(record) = reader.next_record().await.unwrap() {
        got.push((
            record.offset,
            record.producer_sequence,
            record.key.clone(),
            record.value.clone(),
        ));
    }
    assert_eq!(
        got,
        vec![
            (LogOffset(0), 10, b"alpha".to_vec(), b"one".to_vec()),
            (LogOffset(1), 11, b"beta".to_vec(), b"two".to_vec()),
            (LogOffset(2), 12, b"alpha".to_vec(), b"three".to_vec()),
        ]
    );
    let mut tail = LogReader::open(&root, partition, config, LogOffset(2))
        .await
        .unwrap();
    let record = tail.next_record().await.unwrap().unwrap();
    assert_eq!(record.value, b"three");
    assert!(tail.next_record().await.unwrap().is_none());
    assert!(matches!(
        LogReader::open(&root, partition, config, LogOffset(99)).await,
        Err(StorageError::OffsetOutOfRange { .. })
    ));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn segment_rotation_at_size_threshold() {
    let root = temp_root("rotation");
    let partition = PartitionId(0);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        for i in 0..30u64 {
            log.append(i, b"k", &[b'x'; 40]).await.unwrap();
        }
        assert!(
            log.segments().len() > 1,
            "expected rotation, got {} segments",
            log.segments().len()
        );
        for segment in &log.segments()[..log.segments().len() - 1] {
            assert!(
                segment.size_bytes <= config.max_segment_size,
                "sealed segment {} bytes",
                segment.size_bytes
            );
            assert!(segment.record_count > 0);
        }
        assert_eq!(
            log.segments().iter().map(|s| s.record_count).sum::<u64>(),
            30
        );
    }
    let mut reader = LogReader::open(&root, partition, config, LogOffset::ZERO)
        .await
        .unwrap();
    let mut count = 0u64;
    let mut last_seq = None;
    while let Some(record) = reader.next_record().await.unwrap() {
        assert_eq!(record.offset, LogOffset(count));
        last_seq = Some(record.producer_sequence);
        count += 1;
    }
    assert_eq!(count, 30);
    assert_eq!(last_seq, Some(29));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn segment_rotation_by_age() {
    let root = temp_root("age-rotation");
    let partition = PartitionId(1);
    let config = SegmentConfig {
        max_segment_size: 1 << 20,
        max_segment_age: Some(Duration::from_millis(1)),
        max_record_size: 8192,
    };
    let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
    log.append(0, b"k", b"v").await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    log.append(1, b"k", b"v").await.unwrap();
    assert_eq!(log.segments().len(), 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn oversized_record_rejected_and_single_big_record_gets_own_segment() {
    let root = temp_root("oversized");
    let partition = PartitionId(2);
    let config = small_config();
    let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
    let err = log.append(0, b"k", &vec![b'x'; 9000]).await.unwrap_err();
    assert!(matches!(err, StorageError::RecordTooLarge { .. }));
    log.append(0, b"k", &vec![b'x'; 600]).await.unwrap();
    log.append(1, b"k", b"small").await.unwrap();
    assert_eq!(log.segments().len(), 2);
    assert!(log.segments()[0].size_bytes > config.max_segment_size);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn non_increasing_sequence_rejected() {
    let root = temp_root("seq-order");
    let mut log = SegmentedLog::open(&root, PartitionId(0), small_config())
        .await
        .unwrap();
    log.append(5, b"k", b"v").await.unwrap();
    assert!(log.append(5, b"k", b"v").await.is_err());
    assert!(log.append(4, b"k", b"v").await.is_err());
    assert_eq!(log.end_offset(), LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

async fn corrupt_byte(path: &std::path::Path, offset: u64) {
    let mut file = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
    file.seek(SeekFrom::Start(offset)).await.unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).await.unwrap();
    file.seek(SeekFrom::Start(offset)).await.unwrap();
    file.write_all(&[byte[0] ^ 0xFF]).await.unwrap();
    file.flush().await.unwrap();
}

#[tokio::test]
async fn torn_tail_partial_record_is_truncated_on_recovery() {
    let root = temp_root("torn-partial");
    let partition = PartitionId(4);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"committed").await.unwrap();
        log.append(1, b"k", b"also-committed").await.unwrap();
        log.sync_active().await.unwrap();
    }
    let seg = root
        .join("partition-000004")
        .join("00000000000000000000.seg");
    let good_len = tokio::fs::metadata(&seg).await.unwrap().len();
    {
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&seg)
            .await
            .unwrap();
        file.write_all(&[0, 0, 0, 40, 1, 0xDE, 0xAD]).await.unwrap();
        file.sync_all().await.unwrap();
    }
    let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
    assert_eq!(log.recovery().records_recovered, 2);
    assert_eq!(log.recovery().torn_tail_truncated_bytes, 7);
    assert_eq!(tokio::fs::metadata(&seg).await.unwrap().len(), good_len);
    log.append(2, b"k", b"after-recovery").await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn torn_tail_of_last_record_truncated_but_committed_records_survive() {
    let root = temp_root("torn-last");
    let partition = PartitionId(5);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"survivor").await.unwrap();
        log.append(1, b"k", b"torn-record").await.unwrap();
    }
    let seg = root
        .join("partition-000005")
        .join("00000000000000000000.seg");
    let len = tokio::fs::metadata(&seg).await.unwrap().len() as u64;
    corrupt_byte(&seg, len - 1).await;
    let log = SegmentedLog::open(&root, partition, config).await.unwrap();
    assert_eq!(log.recovery().records_recovered, 1);
    assert!(log.recovery().torn_tail_truncated_bytes > 0);
    let mut reader = LogReader::open(&root, partition, config, LogOffset::ZERO)
        .await
        .unwrap();
    let record = reader.next_record().await.unwrap().unwrap();
    assert_eq!(record.value, b"survivor");
    assert!(reader.next_record().await.unwrap().is_none());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn crc_corruption_in_sealed_segment_is_hard_error() {
    let root = temp_root("sealed-corrupt");
    let partition = PartitionId(6);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        for i in 0..30u64 {
            log.append(i, b"k", &[b'x'; 40]).await.unwrap();
        }
        assert!(log.segments().len() > 1);
    }
    let seg = root
        .join("partition-000006")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 30).await;
    let err = match SegmentedLog::open(&root, partition, config).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn crc_corruption_in_middle_of_active_segment_is_hard_error() {
    let root = temp_root("middle-corrupt");
    let partition = PartitionId(7);
    let config = SegmentConfig {
        max_segment_size: 1 << 20,
        max_segment_age: None,
        max_record_size: 8192,
    };
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"first-record").await.unwrap();
        log.append(1, b"k", b"second-record").await.unwrap();
        log.append(2, b"k", b"third-record").await.unwrap();
    }
    let seg = root
        .join("partition-000007")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 30).await;
    let err = match SegmentedLog::open(&root, partition, config).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn restart_recovers_and_continues_appending() {
    let root = temp_root("restart");
    let partition = PartitionId(8);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        for i in 0..10u64 {
            log.append(i, b"k", b"v").await.unwrap();
        }
    }
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        assert_eq!(log.recovery().records_recovered, 10);
        assert_eq!(log.end_offset(), LogOffset(10));
        log.append(10, b"k", b"resumed").await.unwrap();
    }
    let mut reader = LogReader::open(&root, partition, config, LogOffset(10))
        .await
        .unwrap();
    assert_eq!(
        reader.next_record().await.unwrap().unwrap().value,
        b"resumed"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn reader_sees_records_appended_after_open() {
    let root = temp_root("live-reader");
    let partition = PartitionId(9);
    let config = small_config();
    let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
    log.append(0, b"k", b"early").await.unwrap();
    let mut reader = LogReader::open(&root, partition, config, LogOffset::ZERO)
        .await
        .unwrap();
    assert_eq!(reader.next_record().await.unwrap().unwrap().value, b"early");
    assert!(reader.next_record().await.unwrap().is_none());
    log.append(1, b"k", b"late").await.unwrap();
    let mut late = None;
    for _ in 0..100 {
        if let Some(record) = reader.next_record().await.unwrap() {
            late = Some(record);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(late.unwrap().value, b"late");
    drop(log);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn partial_body_of_final_record_is_torn_and_truncated() {
    let root = temp_root("torn-partial-body");
    let partition = PartitionId(11);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"survivor").await.unwrap();
        log.append(1, b"k", b"body-cut-short").await.unwrap();
    }
    let seg = root
        .join("partition-000011")
        .join("00000000000000000000.seg");
    let len = tokio::fs::metadata(&seg).await.unwrap().len();
    tokio::fs::OpenOptions::new()
        .write(true)
        .open(&seg)
        .await
        .unwrap()
        .set_len(len - 3)
        .await
        .unwrap();
    let log = SegmentedLog::open(&root, partition, config).await.unwrap();
    assert_eq!(log.recovery().records_recovered, 1);
    assert!(log.recovery().torn_tail_truncated_bytes > 0);
    let mut reader = LogReader::open(&root, partition, config, LogOffset::ZERO)
        .await
        .unwrap();
    assert_eq!(
        reader.next_record().await.unwrap().unwrap().value,
        b"survivor"
    );
    assert!(reader.next_record().await.unwrap().is_none());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn invalid_version_in_final_record_is_torn() {
    let root = temp_root("version-final");
    let partition = PartitionId(12);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"v1").await.unwrap();
        log.append(1, b"k", b"v2").await.unwrap();
    }
    let seg = root
        .join("partition-000012")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 28 + 4).await;
    let log = SegmentedLog::open(&root, partition, config).await.unwrap();
    assert_eq!(log.recovery().records_recovered, 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn invalid_version_with_valid_records_after_is_corruption() {
    let root = temp_root("version-middle");
    let partition = PartitionId(13);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"v1").await.unwrap();
        log.append(1, b"k", b"v2").await.unwrap();
        log.append(2, b"k", b"v3").await.unwrap();
    }
    let seg = root
        .join("partition-000013")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 4).await;
    let err = match SegmentedLog::open(&root, partition, config).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            StorageError::Corruption { .. } | StorageError::UnsupportedVersion { .. }
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn corrupted_length_with_valid_records_after_is_corruption() {
    let root = temp_root("length-middle");
    let partition = PartitionId(14);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"v1").await.unwrap();
        log.append(1, b"k", b"v2").await.unwrap();
        log.append(2, b"k", b"v3").await.unwrap();
    }
    let seg = root
        .join("partition-000014")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 0).await;
    let err = match SegmentedLog::open(&root, partition, config).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn corrupted_length_in_final_record_fails_hard_not_truncated() {
    let root = temp_root("length-final");
    let partition = PartitionId(15);
    let config = small_config();
    {
        let mut log = SegmentedLog::open(&root, partition, config).await.unwrap();
        log.append(0, b"k", b"v1").await.unwrap();
        log.append(1, b"k", b"v2").await.unwrap();
    }
    let seg = root
        .join("partition-000015")
        .join("00000000000000000000.seg");
    corrupt_byte(&seg, 28).await;
    let err = match SegmentedLog::open(&root, partition, config).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn invalid_segment_config_rejected() {
    let root = temp_root("bad-config");
    assert!(SegmentedLog::open(
        &root,
        PartitionId(0),
        SegmentConfig {
            max_segment_size: 1,
            max_segment_age: None,
            max_record_size: 8192
        }
    )
    .await
    .is_err());
    assert!(SegmentedLog::open(
        &root,
        PartitionId(0),
        SegmentConfig {
            max_segment_size: 512,
            max_segment_age: Some(Duration::ZERO),
            max_record_size: 8192
        }
    )
    .await
    .is_err());
    assert!(SegmentedLog::open(
        &root,
        PartitionId(0),
        SegmentConfig {
            max_segment_size: 512,
            max_segment_age: None,
            max_record_size: 4
        }
    )
    .await
    .is_err());
    let _ = std::fs::remove_dir_all(&root);
}
