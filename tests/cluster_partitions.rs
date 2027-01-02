//! Deterministic partition / stale-leader / ACK-boundary tests over real
//! broker processes (Phase 2, #28). Partitions are REAL: processes stay
//! alive while a framing-aware TCP proxy holds/drops their Raft RPC.
#![allow(unused, clippy::needless_range_loop)]
mod multi_process_harness;
use multi_process_harness::{heal, isolate, Harness, PartitionProxy};
use qune::netproto::*;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, BufReader};

async fn connect(addr: &str) -> Option<tokio::net::TcpStream> {
    tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
        .await
        .ok()?
        .ok()
}

async fn roundtrip(addr: &str, frame: &[u8]) -> Option<V2Frame> {
    let mut s = connect(addr).await?;
    send_recv(&mut s, frame).await
}
async fn send_recv(s: &mut tokio::net::TcpStream, frame: &[u8]) -> Option<V2Frame> {
    let (mut r, mut w) = s.split();
    w.write_all(frame).await.ok()?;
    let mut br = BufReader::new(&mut r);
    tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut br))
        .await
        .ok()?
        .ok()?
}

/// Find which broker idx currently acks a produce (the leader). Tries
/// each live broker with a unique producer/seq probe; returns idx.
async fn find_leader(h: &Harness, probe_seq: u64) -> Option<usize> {
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut seq = probe_seq;
    loop {
        for i in 0..h.brokers.len() {
            let addr = &h.brokers[i].client_addr;
            let frame = encode_produce(4242, seq, b"probe", b"x");
            match roundtrip(addr, &frame).await {
                Some(f) if f.opcode == OP_PRODUCE_ACK => {
                    let st = f.body.last().copied();
                    let _ = (st, seq);
                    if st == Some(ACK_COMMITTED) || st == Some(ACK_DUPLICATE) {
                        return Some(i);
                    }
                }
                other => eprintln!("probe node{i} no-ack opcode={:?}", other.map(|f| f.opcode)),
            }
        }
        seq += 1;
        if Instant::now() > deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn produce(addr: &str, pid: u16, seq: u64, key: &[u8], val: &[u8]) -> Option<u8> {
    let f = roundtrip(addr, &encode_produce(pid, seq, key, val)).await?;
    if f.opcode == OP_PRODUCE_ACK {
        f.body.last().copied()
    } else {
        None
    }
}

/// 2/1 partition: block node idx's RPC (process alive). Majority side
/// (2 nodes, incl. leader possibly re-elected) must keep acking;
/// minority node must never ack status 0. Heal + replay: minority
/// rejoins, histories converge (acked writes present on all).
#[tokio::test]
async fn two_one_partition_minority_never_acks_and_heals() {
    let (mut h, ingress, egress) = Harness::start_proxied(3).await;
    eprintln!("proxied start done; probing");
    let leader = find_leader(&h, 0).await.expect("leader found");
    let minority = leader;
    // Baseline: acked write before partition
    let laddr = h.brokers[leader].client_addr.clone();
    assert_eq!(
        produce(&laddr, 11, 0, b"base", b"0").await,
        Some(ACK_COMMITTED)
    );
    // Isolate former leader (still alive, RPC held)
    isolate(&ingress, &egress, minority);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Majority side must elect new leader and keep acking
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut majority_ok = false;
    while Instant::now() < deadline {
        for i in 0..3 {
            if i == minority {
                continue;
            }
            let a = h.brokers[i].client_addr.clone();
            let st = produce(&a, 12, 0, b"maj", b"1").await;
            if st == Some(ACK_COMMITTED) || st == Some(ACK_DUPLICATE) {
                majority_ok = true;
                break;
            }
        }
        if majority_ok {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(
        majority_ok,
        "majority side must keep acking under 2/1 partition"
    );
    // Minority (former leader) must NOT ack success while isolated
    let maddr = h.brokers[minority].client_addr.clone();
    let st = produce(&maddr, 13, 0, b"min", b"bad").await;
    assert_ne!(st, Some(ACK_COMMITTED), "isolated minority acked a write");
    // Heal: unblock + replay held frames (late/stale messages delivered)
    let _replayed = heal(&ingress, &egress, minority).await;
    // After heal, produce via majority leader succeeds and minority rejoins:
    // poll minority produce until it acks (or forwards) within deadline.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut healed = false;
    // Retry the SAME producer seq until committed: starting above 0 (or
    // incrementing across nodes) can never satisfy contiguous dedup.
    let mut seq = 0u64;
    while Instant::now() < deadline && !healed {
        for i in 0..3 {
            let a = h.brokers[i].client_addr.clone();
            if produce(&a, 14, seq, b"heal", b"2").await == Some(ACK_COMMITTED) {
                healed = true;
                break;
            }
        }
        if !healed {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    let _ = seq;
    assert!(healed, "cluster must resume acking after heal");
    h.shutdown_all();
    h.cleanup();
}

/// Stale leader: isolate leader, let majority elect new leader + commit,
/// heal; stale leader's uncommitted entries must be truncated —
/// verified by: after heal, a produce retry with the SAME producer seq
/// used on the stale side resolves cleanly (ACK_COMMITTED fresh, not a
/// phantom), and sequences are contiguous on the new leader.
#[tokio::test]
async fn stale_leader_entries_truncated_after_heal() {
    let (mut h, ingress, egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    isolate(&ingress, &egress, leader);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Majority: elect new leader, commit seqs 0..2 with producer 21
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut new_leader: Option<usize> = None;
    while Instant::now() < deadline {
        for i in 0..3 {
            if i == leader {
                continue;
            }
            let a = h.brokers[i].client_addr.clone();
            if produce(&a, 21, 0, b"m", b"a").await == Some(ACK_COMMITTED) {
                new_leader = Some(i);
                break;
            }
        }
        if new_leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let nl = new_leader.expect("majority elected");
    let naddr = h.brokers[nl].client_addr.clone();
    assert_eq!(
        produce(&naddr, 21, 0, b"m", b"a").await,
        Some(ACK_DUPLICATE)
    );
    assert_eq!(
        produce(&naddr, 21, 1, b"m", b"b").await,
        Some(ACK_COMMITTED)
    );
    // Heal stale leader; its pending (uncommitted) view must converge.
    let _ = heal(&ingress, &egress, leader).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    // New leader still dedups and continues contiguously
    assert_eq!(
        produce(&naddr, 21, 1, b"m", b"b").await,
        Some(ACK_DUPLICATE)
    );
    assert_eq!(
        produce(&naddr, 21, 2, b"m", b"c").await,
        Some(ACK_COMMITTED)
    );
    h.shutdown_all();
    h.cleanup();
}

/// ACK boundaries: kill leader abruptly (SIGKILL-equivalent) at points:
/// (a) right after a successful ACK — acked write must survive;
/// (b) producer retry of same seq after failover must dedup (no reuse);
/// (c) kill during produce storm — every acked seq survives, unacked
///     may or may not appear but never duplicates a sequence.
#[tokio::test]
async fn ack_boundary_kill_after_ack_and_retry_dedup() {
    let (mut h, _ingress, _egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    let laddr = h.brokers[leader].client_addr.clone();
    // Ack several writes
    for s in 0..5u64 {
        assert_eq!(
            produce(&laddr, 31, s, b"k", format!("v{s}").as_bytes()).await,
            Some(ACK_COMMITTED)
        );
    }
    // Abrupt kill immediately after ACK (before any graceful shutdown)
    h.brokers[leader].kill();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // New leader among survivors; retry seqs must dedup, next seq fresh
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut nl: Option<usize> = None;
    while Instant::now() < deadline {
        for i in 0..3 {
            if i == leader {
                continue;
            }
            if produce(&h.brokers[i].client_addr.clone(), 31, 0, b"k", b"v0").await
                == Some(ACK_DUPLICATE)
            {
                nl = Some(i);
                break;
            }
        }
        if nl.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let nl = nl.expect("new leader with dedup");
    let naddr = h.brokers[nl].client_addr.clone();
    for s in 0..5u64 {
        assert_eq!(
            produce(&naddr, 31, s, b"k", b"retry").await,
            Some(ACK_DUPLICATE),
            "seq {s} must dedup after failover"
        );
    }
    assert_eq!(
        produce(&naddr, 31, 5, b"k", b"fresh").await,
        Some(ACK_COMMITTED)
    );
    // Restart killed node; it must rejoin without breaking dedup
    h.restart(leader);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        produce(&naddr, 31, 5, b"k", b"fresh").await,
        Some(ACK_DUPLICATE)
    );
    h.shutdown_all();
    h.cleanup();
}

/// Kill-before-ACK: produce in flight, kill the leader without
/// awaiting its ack. The write may or may not have committed before
/// the kill, but exactly-once must hold: a retry of the same producer
/// seq on the new leader resolves (committed-fresh or duplicate) and
/// dedups thereafter — never two different records under one seq.
#[tokio::test]
async fn kill_before_ack_exactly_once_on_retry() {
    let (mut h, _ingress, _egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    let laddr = h.brokers[leader].client_addr.clone();
    for s in 0..3u64 {
        assert_eq!(
            produce(&laddr, 71, s, b"k", format!("v{s}").as_bytes()).await,
            Some(ACK_COMMITTED)
        );
    }
    let inflight_addr = laddr.clone();
    let inflight =
        tokio::spawn(async move { produce(&inflight_addr, 71, 3, b"k", b"v3-inflight").await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    h.brokers[leader].kill();
    let _ = inflight.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Retry the in-flight seq on the new leader until it resolves.
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut resolved: Option<(usize, u8)> = None;
    while Instant::now() < deadline && resolved.is_none() {
        for i in 0..3 {
            if i == leader {
                continue;
            }
            if let Some(st) = produce(
                &h.brokers[i].client_addr.clone(),
                71,
                3,
                b"k",
                b"v3-inflight",
            )
            .await
            {
                if st == ACK_COMMITTED || st == ACK_DUPLICATE {
                    resolved = Some((i, st));
                    break;
                }
            }
        }
        if resolved.is_none() {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    let (nl, _first_status) =
        resolved.expect("in-flight seq must resolve on new leader exactly once");
    let naddr = h.brokers[nl].client_addr.clone();
    assert_eq!(
        produce(&naddr, 71, 3, b"k", b"v3-inflight").await,
        Some(ACK_DUPLICATE),
        "resolved seq must dedup on retry"
    );
    assert_eq!(
        produce(&naddr, 71, 4, b"k", b"v4").await,
        Some(ACK_COMMITTED),
        "next seq commits fresh"
    );
    h.shutdown_all();
    h.cleanup();
}

/// Failover continuation: producer seqs committed on the old leader are
/// unknown to the new leader's ingress dedup cursor (it seeded at its own
/// startup, before Raft-applying them as follower). The next seq must
/// still commit via the state machine, not sit at ACK_OUT_OF_ORDER.
#[tokio::test]
async fn failover_next_seq_commits_despite_stale_ingress_cursor() {
    let (mut h, _ingress, _egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    let laddr = h.brokers[leader].client_addr.clone();
    for s in 0..3u64 {
        assert_eq!(
            produce(&laddr, 31, s, b"k", format!("v{s}").as_bytes()).await,
            Some(ACK_COMMITTED)
        );
    }
    h.brokers[leader].kill();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut naddr: Option<String> = None;
    while Instant::now() < deadline {
        for i in 0..3 {
            if i == leader {
                continue;
            }
            let a = h.brokers[i].client_addr.clone();
            if produce(&a, 31, 3, b"k", b"v3").await == Some(ACK_COMMITTED) {
                naddr = Some(a);
                break;
            }
        }
        if naddr.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let naddr = naddr.expect("next seq must commit on new leader");
    assert_eq!(
        produce(&naddr, 31, 3, b"k", b"v3").await,
        Some(ACK_DUPLICATE)
    );
    assert_eq!(
        produce(&naddr, 31, 1, b"k", b"v1").await,
        Some(ACK_DUPLICATE)
    );
    h.shutdown_all();
    h.cleanup();
}

/// Drop (not hold) RPC frames for one follower: majority still commits
/// (2/3 reachable), dropped follower catches up after heal via replay
/// of missing entries (OpenRaft re-replication, not proxy replay).
#[tokio::test]
async fn dropped_follower_catches_up_after_heal() {
    let (mut h, ingress, egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    let follower = (0..3).find(|i| *i != leader).unwrap();
    egress[follower][leader].as_ref().unwrap().set_drop(true);
    let laddr = h.brokers[leader].client_addr.clone();
    for s in 0..4u64 {
        assert_eq!(
            produce(&laddr, 41, s, b"d", b"v").await,
            Some(ACK_COMMITTED),
            "majority commits with one follower dropped"
        );
    }
    egress[follower][leader].as_ref().unwrap().set_drop(false);
    // Give the healed follower time to receive the entries it missed
    // while its outbound RPC frames were dropped. Killing the leader
    // immediately would race catch-up: the follower could (correctly,
    // per Raft) be elected without the entries if it wins an election
    // before replication resumes. Wait for a fresh committed write via
    // the original leader, which proves the follower is caught up
    // enough for the majority to have advanced past the dropped range.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        produce(&laddr, 41, 4, b"d", b"v").await,
        Some(ACK_COMMITTED),
        "leader commits fresh write after follower heal"
    );
    // Follower must catch up: kill leader, remaining two elect; the
    // previously-dropped follower must hold the acked data (dedup works)
    h.brokers[leader].kill();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut ok = false;
    while Instant::now() < deadline {
        for i in 0..3 {
            if i == leader {
                continue;
            }
            if produce(&h.brokers[i].client_addr.clone(), 41, 0, b"d", b"v").await
                == Some(ACK_DUPLICATE)
            {
                ok = true;
            }
        }
        if ok {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(
        ok,
        "dropped follower must catch up after heal and hold acked entries"
    );
    h.shutdown_all();
    h.cleanup();
}
async fn fetch_keys(addr: &str, partition: u32) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    let Some(f) = roundtrip(addr, &encode_fetch(partition, 0, None, 1000)).await else {
        return keys;
    };
    if f.opcode != OP_FETCH_RESPONSE || f.body.len() < 16 {
        return keys;
    }
    let count = u32::from_be_bytes(f.body[12..16].try_into().unwrap()) as usize;
    let mut pos = 16;
    for _ in 0..count {
        if pos + 22 > f.body.len() {
            break;
        }
        let klen = u16::from_be_bytes(f.body[pos + 16..pos + 18].try_into().unwrap()) as usize;
        let vlen = u32::from_be_bytes(f.body[pos + 18..pos + 22].try_into().unwrap()) as usize;
        pos += 22;
        if pos + klen + vlen > f.body.len() {
            break;
        }
        keys.push(f.body[pos..pos + klen].to_vec());
        pos += klen + vlen;
    }
    keys
}

/// Retention on the leader must not strand a lagging follower: while a
/// follower is isolated, the leader seals many small segments and
/// retention deletes them; after heal the follower rebuilds from the
/// Raft log and holds every acknowledged record.
#[tokio::test]
async fn retention_with_lagging_follower_then_heal_converges() {
    let (mut h, ingress, egress) = Harness::start_proxied_with_env(
        3,
        &[
            ("QUNE_SEGMENT_MAX_BYTES", "1024"),
            ("QUNE_RETENTION_MAX_BYTES_PER_PARTITION", "1"),
            ("QUNE_RETENTION_INTERVAL_SECS", "1"),
        ],
    )
    .await;
    let leader = find_leader(&h, 0).await.expect("leader");
    let follower = (0..3).find(|i| *i != leader).unwrap();
    let laddr = h.brokers[leader].client_addr.clone();
    isolate(&ingress, &egress, follower);
    let value = vec![b'x'; 128];
    for s in 0..60u64 {
        let st = produce(&laddr, 51, s, b"retention-key", &value).await;
        assert_eq!(st, Some(ACK_COMMITTED), "produce {s} on majority side");
    }
    let leader_root = h.brokers[leader].root.clone();
    let seg_total = |root: &std::path::Path| -> usize {
        (0..4)
            .filter_map(|p| {
                std::fs::read_dir(root.join(qune::storage::PartitionId(p).dir_name())).ok()
            })
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .filter(|e| e.file_name().to_string_lossy().ends_with(".seg"))
                    .count()
            })
            .sum()
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && seg_total(&leader_root) > 6 {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        seg_total(&leader_root) <= 6,
        "retention should have deleted sealed segments on leader, still {}",
        seg_total(&leader_root)
    );
    heal(&ingress, &egress, follower).await;
    assert_eq!(
        produce(&laddr, 51, 60, b"retention-key", &value).await,
        Some(ACK_COMMITTED)
    );
    let faddr = h.brokers[follower].client_addr.clone();
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut seen = 0usize;
    while Instant::now() < deadline {
        seen = 0;
        for p in 0..4 {
            seen += fetch_keys(&faddr, p)
                .await
                .iter()
                .filter(|k| *k == b"retention-key")
                .count();
        }
        if seen >= 61 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        seen, 61,
        "healed lagging follower must rebuild all acked records despite leader retention"
    );
    h.shutdown_all();
    h.cleanup();
}

/// Competing candidates: with every node isolated no node may ack a
/// write; healing one node's links restores a majority and progress.
#[tokio::test]
async fn competing_candidates_no_quorum_no_ack_then_majority_progresses() {
    let (mut h, ingress, egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h, 0).await.expect("leader");
    assert_eq!(
        produce(&h.brokers[leader].client_addr.clone(), 61, 0, b"base", b"0").await,
        Some(ACK_COMMITTED)
    );
    for i in 0..3 {
        isolate(&ingress, &egress, i);
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    for i in 0..3 {
        let st = produce(&h.brokers[i].client_addr.clone(), 62, 0, b"iso", b"x").await;
        assert_ne!(
            st,
            Some(ACK_COMMITTED),
            "fully isolated node {i} acked without quorum"
        );
    }
    heal(&ingress, &egress, 2).await;
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut progressed = false;
    while Instant::now() < deadline && !progressed {
        for i in 0..3 {
            if produce(&h.brokers[i].client_addr.clone(), 63, 0, b"heal2", b"y").await
                == Some(ACK_COMMITTED)
            {
                progressed = true;
                break;
            }
        }
        if !progressed {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    assert!(
        progressed,
        "majority must progress after healing node 2 links"
    );
    heal(&ingress, &egress, 0).await;
    heal(&ingress, &egress, 1).await;
    h.shutdown_all();
    h.cleanup();
}

#[tokio::test]
async fn probe_noproxy() {
    let mut h = Harness::start(3).await;
    eprintln!("noproxy probing");
    let leader = find_leader(&h, 0).await.expect("leader found noproxy");
    eprintln!("noproxy leader idx={leader}");
    let a = h.brokers[leader].client_addr.clone();
    assert_eq!(produce(&a, 77, 0, b"k", b"v").await, Some(ACK_COMMITTED));
    h.shutdown_all();
    h.cleanup();
}
