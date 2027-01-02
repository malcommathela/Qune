//! Phase 4 / Issue #6 hardening tests: connection limits, idle timeouts,
//! metrics, deterministic parser fuzzing, corruption fuzzing, concurrent
//! stress with a tiny (slow-consumption) window, and shutdown mid-workload.
use qune::commit::{CommitConfig, CommitJournal, DurableVisibility, JOURNAL_FILE_NAME};
use qune::dispatcher::{spawn_dispatcher_with_acks, DispatcherConfig};
use qune::frame::{encode_frame, read_frame, FrameLimits, RawMessage};
use qune::metrics::Metrics;
use qune::netproto::{
    encode_commit_offset, encode_fetch, encode_produce, parse_commit, parse_fetch, parse_produce,
};
use qune::server::{run_server_with_config, ServerConfig};
use qune::storage::{crc32, LogOffset, LogReader, PartitionId, SegmentConfig, SegmentedLog};
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("qune-hardening-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// Small deterministic PRNG (xorshift64*) — fixed seed, no flakiness.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

const SEG: SegmentConfig = SegmentConfig {
    max_segment_size: 4096,
    max_segment_age: None,
    max_record_size: 8192,
};

fn tiny_config(root: PathBuf) -> DispatcherConfig {
    DispatcherConfig {
        replication: None,
        storage_root: root,
        lane_count: 2,
        lane_capacity: 2,
        segment_config: SEG,
        reorder_capacity: 8,
        completion_capacity: 2,
        commit: CommitConfig {
            max_batch: 4,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    }
}

// ---------------- connection limits / idle timeout ----------------

#[tokio::test]
async fn connection_limit_rejects_excess_and_counts_metrics() {
    let metrics = Arc::new(Metrics::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = mpsc::channel::<RawMessage>(16);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(run_server_with_config(
        listener,
        tx,
        ServerConfig {
            max_connections: 1,
            metrics: Some(metrics.clone()),
            ..ServerConfig::default()
        },
        shutdown_rx,
    ));
    // First connection occupies the only permit and stays open.
    let mut c1 = TcpStream::connect(addr).await.unwrap();
    c1.write_all(&encode_frame(b"k", b"v1").unwrap())
        .await
        .unwrap();
    // Second connection: accepted at TCP level, then dropped at the limit.
    let mut c2 = TcpStream::connect(addr).await.unwrap();
    let _ = c2.write_all(&encode_frame(b"k", b"v2").unwrap()).await;
    let mut buf = [0u8; 8];
    let read = tokio::time::timeout(Duration::from_secs(3), c2.read(&mut buf)).await;
    // It must not be served: either immediate EOF/reset or timeout with
    // nothing forwarded for it.
    let forwarded_before_close = rx.try_recv().map(|_| ()).is_ok();
    assert!(matches!(read, Ok(Ok(0)) | Ok(Err(_))) || !forwarded_before_close);
    let snap = metrics.snapshot();
    assert_eq!(snap.connections_accepted, 2, "{snap:?}");
    assert_eq!(snap.connections_rejected, 1, "{snap:?}");
    assert_eq!(snap.active_connections, 1, "{snap:?}");
    // The admitted connection's frame is the only thing forwarded.
    if !forwarded_before_close {
        let msg = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.value, b"v1");
    }
    assert!(rx.try_recv().is_err(), "rejected connection frame leaked");
    drop(c1);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    assert_eq!(metrics.snapshot().active_connections, 0);
}

#[tokio::test]
async fn idle_timeout_closes_silent_connection() {
    let metrics = Arc::new(Metrics::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, _rx) = mpsc::channel::<RawMessage>(4);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(run_server_with_config(
        listener,
        tx,
        ServerConfig {
            idle_timeout: Some(Duration::from_millis(100)),
            metrics: Some(metrics.clone()),
            ..ServerConfig::default()
        },
        shutdown_rx,
    ));
    let mut client = TcpStream::connect(addr).await.unwrap();
    let started = Instant::now();
    let mut buf = [0u8; 4];
    let n = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf))
        .await
        .expect("server should close idle connection")
        .unwrap();
    assert_eq!(n, 0, "idle connection closed by server");
    assert!(started.elapsed() < Duration::from_secs(5));
    // Give the handler a moment to record the metric (it records before close
    // is observed client-side, so this should already hold).
    assert_eq!(metrics.snapshot().idle_timeouts, 1);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
}

// ---------------- metrics through the real pipeline ----------------

#[tokio::test]
async fn metrics_track_admission_retirement_and_render_prometheus() {
    let root = temp_root("metrics");
    let metrics = Arc::new(Metrics::new());
    let visibility = Arc::new(DurableVisibility::new());
    let (tx, rx) = mpsc::channel(64);
    let (ack_tx, mut ack_rx) = mpsc::channel(64);
    let mut config = tiny_config(root);
    config.metrics = Some(metrics.clone());
    let handle = spawn_dispatcher_with_acks(rx, config, visibility.clone(), ack_tx).unwrap();
    for i in 0..20u32 {
        tx.send(RawMessage {
            key: format!("k{}", i % 3).into_bytes(),
            value: i.to_le_bytes().to_vec(),
        })
        .await
        .unwrap();
    }
    for expect in 0..20u64 {
        let ack = tokio::time::timeout(Duration::from_secs(10), ack_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ack.sequence, expect);
    }
    drop(tx);
    handle.await.unwrap().unwrap();
    let snap = metrics.snapshot();
    assert_eq!(snap.records_admitted, 20, "{snap:?}");
    assert_eq!(snap.records_retired, 20, "{snap:?}");
    assert_eq!(snap.lag_records, 0, "{snap:?}");
    assert!(snap.journal_batches >= 1);
    assert_eq!(visibility.watermark(), Some(19));
    let text = metrics.prometheus();
    assert!(text.contains("qune_records_retired_total 20"), "{text}");
    assert!(text.contains("# TYPE qune_lag_records gauge"));
}

// ---------------- deterministic fuzz: frame parser ----------------

#[tokio::test]
async fn frame_parser_never_panics_on_mutated_or_truncated_input() {
    let valid = encode_frame(b"some-key", b"some-value-payload").unwrap();
    let limits = FrameLimits::default();
    let mut rng = Lcg(0x1234_5678_9abc_def1);
    for _ in 0..4000 {
        let mut bytes = valid.clone();
        match rng.below(3) {
            0 => {
                // truncate at a random point
                bytes.truncate(rng.below(bytes.len()));
            }
            1 => {
                // flip random bytes
                for _ in 0..rng.below(6) {
                    let i = rng.below(bytes.len());
                    bytes[i] ^= (rng.next() as u8) | 1;
                }
            }
            _ => {
                // fully random garbage of random length
                bytes = (0..rng.below(80)).map(|_| rng.next() as u8).collect();
            }
        }
        let mut cursor = Cursor::new(bytes);
        // Must return Ok/Err — never panic, never hang (finite input).
        if let Ok(Some(msg)) = read_frame(&mut cursor, &limits).await {
            // Anything accepted must re-encode coherently.
            let re = encode_frame(&msg.key, &msg.value).unwrap();
            let mut c2 = Cursor::new(re);
            let again = read_frame(&mut c2, &limits).await.unwrap().unwrap();
            assert_eq!(again.key, msg.key);
            assert_eq!(again.value, msg.value);
        }
    }
}

#[tokio::test]
async fn v2_parsers_and_journal_recovery_never_panic_on_mutated_input() {
    let bodies: Vec<Vec<u8>> = vec![
        encode_produce(7, 42, b"key", b"value-payload")[5..].to_vec(),
        encode_fetch(2, 99, Some("group-a"), 16)[5..].to_vec(),
        encode_commit_offset(1, 12345, "group-a")[5..].to_vec(),
    ];
    let mut rng = Lcg(0x5eed_5eed_5eed_5eed);
    for _ in 0..4000 {
        let mut bytes = bodies[rng.below(bodies.len())].clone();
        match rng.below(3) {
            0 => bytes.truncate(rng.below(bytes.len())),
            1 => {
                for _ in 0..rng.below(6) {
                    let i = rng.below(bytes.len());
                    bytes[i] ^= (rng.next() as u8) | 1;
                }
            }
            _ => bytes = (0..rng.below(80)).map(|_| rng.next() as u8).collect(),
        }
        let _ = parse_produce(&bytes);
        let _ = parse_fetch(&bytes);
        let _ = parse_commit(&bytes);
    }
    let root = temp_root("journal-fuzz-src");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        let entries: Vec<_> = (0..4u64)
            .map(|seq| qune::commit::JournalEntry {
                sequence: seq,
                partition: PartitionId(0),
                offset: LogOffset(seq),
                visible_end: LogOffset(seq + 1),
                producer: Some((3, seq)),
            })
            .collect();
        journal.append_batch(&entries).await.unwrap();
    }
    let original = std::fs::read(root.join(JOURNAL_FILE_NAME)).unwrap();
    for trial in 0..200 {
        let dir = temp_root(&format!("journal-fuzz-{trial}"));
        let mut bytes = original.clone();
        for _ in 0..rng.below(4) {
            let at = rng.below(bytes.len());
            bytes[at] ^= (rng.next() as u8).wrapping_add(1);
        }
        std::fs::write(dir.join(JOURNAL_FILE_NAME), &bytes).unwrap();
        if let Ok(journal) = CommitJournal::open(&dir).await {
            assert!(journal.watermark().is_none_or(|w| w < 4), "trial {trial}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------- deterministic fuzz: storage recovery ----------------

#[tokio::test]
async fn corrupted_segment_yields_only_a_valid_prefix_or_a_hard_error() {
    let root = temp_root("corrupt-src");
    {
        let mut log = SegmentedLog::open(&root, PartitionId(0), SEG)
            .await
            .unwrap();
        for seq in 0..5u64 {
            log.append(seq, b"key", &format!("value-{seq}").into_bytes())
                .await
                .unwrap();
        }
        log.sync_active().await.unwrap();
    }
    let seg = root
        .join(PartitionId(0).dir_name())
        .join("00000000000000000000.seg");
    let original = std::fs::read(&seg).unwrap();
    assert_eq!(crc32(b"qune"), crc32(b"qune")); // sanity, keeps import used in all cfgs

    let mut rng = Lcg(0xdead_beef_cafe_f00d);
    for trial in 0..300 {
        let dir = temp_root(&format!("corrupt-{trial}"));
        let pdir = dir.join(PartitionId(0).dir_name());
        std::fs::create_dir_all(&pdir).unwrap();
        let mut bytes = original.clone();
        // Corrupt one offset in the third record's region or beyond.
        let at = rng.below(bytes.len());
        bytes[at] ^= (rng.next() as u8).wrapping_add(1);
        std::fs::write(pdir.join("00000000000000000000.seg"), &bytes).unwrap();

        // LogReader: either a clean prefix (offsets 0..n, sequences 0..n)
        // or a hard error — never a record past the corruption that was
        // not part of the valid prefix, never a panic, never a gap.
        match LogReader::open(&dir, PartitionId(0), SEG, LogOffset::ZERO).await {
            Ok(mut reader) => {
                let mut expect_offset = 0u64;
                let mut hard_error = false;
                while let Some(rec) = match reader.next_record().await {
                    Ok(r) => r,
                    Err(_) => {
                        hard_error = true;
                        None
                    }
                } {
                    // Reader may legitimately stop at a torn/corrupt tail
                    // only via Err; a returned record must be the exact
                    // next prefix record.
                    assert_eq!(rec.offset.0, expect_offset, "trial {trial}");
                    assert_eq!(rec.producer_sequence, expect_offset, "trial {trial}");
                    assert_eq!(rec.value, format!("value-{expect_offset}").into_bytes());
                    expect_offset += 1;
                }
                let _ = hard_error;
                assert!(expect_offset <= 5);
            }
            Err(_) => { /* hard error is always acceptable for corruption */ }
        }
        // SegmentedLog::open must agree: prefix recovery or hard error.
        if let Ok(mut log) = SegmentedLog::open(&dir, PartitionId(0), SEG).await {
            assert!(log.end_offset().0 <= 5);
            let _ = &mut log;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------- stress: concurrent producers, tiny window ----------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_concurrent_producers_bounded_window_then_restart_continues() {
    let root = temp_root("stress");
    let visibility = Arc::new(DurableVisibility::new());
    let (ingress_tx, ingress_rx) = mpsc::channel(16);
    let (ack_tx, mut ack_rx) = mpsc::channel(512);
    let handle = spawn_dispatcher_with_acks(
        ingress_rx,
        tiny_config(root.clone()),
        visibility.clone(),
        ack_tx,
    )
    .unwrap();
    let mut producers = Vec::new();
    for p in 0..4u32 {
        let tx = ingress_tx.clone();
        producers.push(tokio::spawn(async move {
            for i in 0..50u32 {
                tx.send(RawMessage {
                    key: format!("producer-{p}").into_bytes(),
                    value: i.to_le_bytes().to_vec(),
                })
                .await
                .unwrap();
            }
        }));
    }
    drop(ingress_tx);
    for h in producers {
        h.await.unwrap();
    }
    // Every record acked exactly once, sequences 0..200 in order.
    for expect in 0..200u64 {
        let ack = tokio::time::timeout(Duration::from_secs(30), ack_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting ack {expect}"))
            .unwrap();
        assert_eq!(ack.sequence, expect);
    }
    handle.await.unwrap().unwrap();
    assert_eq!(visibility.watermark(), Some(199));

    // Per-producer-key order preserved in storage, all values present.
    for lane in 0..2u32 {
        let mut reader = LogReader::open(&root, PartitionId(lane), SEG, LogOffset::ZERO)
            .await
            .unwrap();
        let mut last: std::collections::HashMap<Vec<u8>, u32> = Default::default();
        while let Some(rec) = reader.next_record().await.unwrap() {
            let v = u32::from_le_bytes(rec.value[..4].try_into().unwrap());
            let prev = last.entry(rec.key.clone()).or_insert(0);
            assert_eq!(v, *prev, "per-key order violated in lane {lane}");
            *prev += 1;
        }
    }

    // Restart: sequences continue at 200 (never reset, never wrap).
    let visibility2 = Arc::new(DurableVisibility::new());
    let (tx2, rx2) = mpsc::channel(64);
    let (ack2_tx, mut ack2_rx) = mpsc::channel(64);
    let handle2 =
        spawn_dispatcher_with_acks(rx2, tiny_config(root.clone()), visibility2, ack2_tx).unwrap();
    for i in 0..10u32 {
        tx2.send(RawMessage {
            key: b"after-restart".to_vec(),
            value: i.to_le_bytes().to_vec(),
        })
        .await
        .unwrap();
    }
    drop(tx2);
    for expect in 200..210u64 {
        let ack = tokio::time::timeout(Duration::from_secs(10), ack2_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ack.sequence, expect);
    }
    handle2.await.unwrap().unwrap();
}

// ---------------- shutdown during active workload ----------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_active_workload_drains_accepted_records() {
    let root = temp_root("shutdown");
    let visibility = Arc::new(DurableVisibility::new());
    let (tx, rx) = mpsc::channel(1024);
    let (ack_tx, mut ack_rx) = mpsc::channel(1024);
    let handle =
        spawn_dispatcher_with_acks(rx, tiny_config(root.clone()), visibility.clone(), ack_tx)
            .unwrap();
    let n: u32 = 100;
    for i in 0..n {
        tx.send(RawMessage {
            key: format!("k{}", i % 5).into_bytes(),
            value: i.to_le_bytes().to_vec(),
        })
        .await
        .unwrap();
    }
    // Immediately close ingress mid-flight: accepted records must drain
    // and be acked; the dispatcher must terminate promptly.
    drop(tx);
    let mut acked = Vec::new();
    while let Some(ack) = tokio::time::timeout(Duration::from_secs(10), ack_rx.recv())
        .await
        .unwrap()
    {
        acked.push(ack.sequence);
        if acked.len() == n as usize {
            break;
        }
    }
    assert_eq!(
        acked.len(),
        n as usize,
        "all accepted records acked on shutdown: {acked:?}"
    );
    assert_eq!(acked, (0..n as u64).collect::<Vec<_>>());
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(visibility.watermark(), Some((n - 1) as u64));
}
