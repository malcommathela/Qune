//! Consumer-group / DLQ replication tests over real broker processes
//! (Phase 2, #28). Real 3-node cluster via the multi-process harness;
//! consumer operations go only to the current leader (followers refuse),
//! and coordinator state must replicate so a new leader can serve the
//! group after failover. Asserts at-least-once only.
//!
//! Binary cluster mode uses partition_count=4 (see src/main.rs), so
//! joins request 4 partitions and fetch scans all of them.
//!
//! IMPORTANT: the server registers group/partition sessions per TCP
//! connection and releases them (leave + release_session) when the
//! connection closes. So each member MUST keep one persistent
//! connection for join -> fetch -> ack/nack, mirroring real clients
//! and tests/end_to_end.rs. Connection-per-request fences the session
//! before the next request (DELIVERY_STALE_SESSION on fetch).
#![allow(unused, clippy::needless_range_loop)]
mod multi_process_harness;
use multi_process_harness::Harness;
use qune::netproto::*;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt as _, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

fn be64(b: &[u8]) -> u64 {
    u64::from_be_bytes(b.try_into().unwrap())
}
fn be32(b: &[u8]) -> u32 {
    u32::from_be_bytes(b.try_into().unwrap())
}

async fn roundtrip(addr: &str, frame: &[u8]) -> Option<V2Frame> {
    let mut s =
        match tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
            .await
        {
            Ok(Ok(s)) => s,
            _ => return None,
        };
    let (mut r, mut w) = s.split();
    w.write_all(frame).await.ok()?;
    let mut br = BufReader::new(&mut r);
    match tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut br)).await {
        Ok(Ok(f)) => f,
        _ => None,
    }
}

/// Persistent connection for one group member (see module docs).
struct Member {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}
impl Member {
    async fn connect(addr: &str) -> Option<Member> {
        let s = match tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::TcpStream::connect(addr),
        )
        .await
        {
            Ok(Ok(s)) => s,
            _ => return None,
        };
        let (r, w) = s.into_split();
        Some(Member {
            reader: BufReader::new(r),
            writer: w,
        })
    }
    async fn request(&mut self, frame: &[u8]) -> Option<V2Frame> {
        self.writer.write_all(frame).await.ok()?;
        match tokio::time::timeout(Duration::from_secs(15), read_v2_frame(&mut self.reader)).await {
            Ok(Ok(f)) => f,
            _ => None,
        }
    }
    async fn join(&mut self, member: &str, group: &str) -> Option<(u64, Vec<(u32, u64)>, u8)> {
        let f = self
            .request(&encode_join_group_v2(4, member, group))
            .await?;
        if f.opcode != OP_JOIN_GROUP_V2_RESPONSE {
            return None;
        }
        parse_group_response_v2(&f.body).ok()
    }
    async fn heartbeat(
        &mut self,
        epoch: u64,
        member: &str,
        group: &str,
    ) -> Option<(u64, Vec<(u32, u64)>, u8)> {
        let f = self
            .request(&encode_heartbeat_frame(epoch, member, group))
            .await?;
        if f.opcode != OP_HEARTBEAT_RESPONSE {
            return None;
        }
        parse_group_response_v2(&f.body).ok()
    }
    async fn leave(&mut self, epoch: u64, member: &str, group: &str) -> Option<u8> {
        let f = self
            .request(&encode_leave_group(epoch, member, group))
            .await?;
        if f.opcode != OP_LEAVE_GROUP_RESPONSE {
            return None;
        }
        parse_group_response_v2(&f.body).ok().map(|(_, _, s)| s)
    }
    async fn reliable_fetch(
        &mut self,
        partition: u32,
        generation: u64,
        group: &str,
    ) -> Option<(u8, Vec<Delivered>)> {
        let f = self
            .request(&encode_reliable_fetch(partition, generation, 10, group))
            .await?;
        if f.opcode != OP_RELIABLE_FETCH_RESPONSE {
            return None;
        }
        let status = f.body[12];
        let count = be32(&f.body[13..17]) as usize;
        let mut pos = 17usize;
        let mut out = Vec::new();
        for _ in 0..count {
            let delivery_id = be64(&f.body[pos..pos + 8]);
            let offset = be64(&f.body[pos + 8..pos + 16]);
            let attempt = be32(&f.body[pos + 24..pos + 28]);
            let key_len =
                u16::from_be_bytes(f.body[pos + 28..pos + 30].try_into().unwrap()) as usize;
            let value_len = be32(&f.body[pos + 30..pos + 34]) as usize;
            let value = f.body[pos + 34 + key_len..pos + 34 + key_len + value_len].to_vec();
            pos += 34 + key_len + value_len;
            out.push(Delivered {
                partition,
                generation,
                delivery_id,
                offset,
                attempt,
                value,
            });
        }
        Some((status, out))
    }
    async fn delivery(&mut self, nack: bool, d: &Delivered, group: &str) -> Option<(u64, u8)> {
        let frame = if nack {
            encode_delivery_nack(
                d.partition,
                d.generation,
                d.delivery_id,
                d.offset,
                group,
                "processing failed",
            )
        } else {
            encode_delivery_ack(d.partition, d.generation, d.delivery_id, d.offset, group)
        };
        let f = self.request(&frame).await?;
        let want = if nack {
            OP_DELIVERY_NACK_RESPONSE
        } else {
            OP_DELIVERY_ACK_RESPONSE
        };
        if f.opcode != want {
            return None;
        }
        Some((be64(&f.body[4..12]), f.body[12]))
    }
    async fn fetch_any(&mut self, owned: &[(u32, u64)], group: &str) -> Vec<Delivered> {
        for &(p, g) in owned {
            if let Some((st, recs)) = self.reliable_fetch(p, g, group).await {
                eprintln!("fetch p{p} gen{g} status={st} count={}", recs.len());
                if st == DELIVERY_OK && !recs.is_empty() {
                    return recs;
                }
            }
        }
        Vec::new()
    }
    /// Fetch one specific partition (returns empty on any non-OK/None).
    async fn fetch_partition(
        &mut self,
        owned: &[(u32, u64)],
        partition: u32,
        group: &str,
    ) -> Vec<Delivered> {
        let g = owned
            .iter()
            .find(|(p, _)| *p == partition)
            .map(|(_, g)| *g)
            .unwrap_or(0);
        match self.reliable_fetch(partition, g, group).await {
            Some((DELIVERY_OK, recs)) => recs,
            _ => Vec::new(),
        }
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

/// Probe uses ONE seq (starting 0) until COMMITTED/DUPLICATE: gate
/// refusals are status 3 and consume no seq; a lost ack retries the
/// same seq and returns DUPLICATE. Incrementing per round would burn
/// seqs and cause permanent OUT_OF_ORDER.
async fn find_leader(h: &Harness) -> Option<usize> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 0u64;
    loop {
        for i in 0..h.brokers.len() {
            let a = &h.brokers[i].client_addr;
            match produce(a, 4242, seq, b"probe", b"x").await {
                Some(ACK_COMMITTED) | Some(ACK_DUPLICATE) => return Some(i),
                _ => {}
            }
        }
        if Instant::now() > deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[derive(Clone, Debug)]
struct Delivered {
    partition: u32,
    generation: u64,
    delivery_id: u64,
    offset: u64,
    attempt: u32,
    value: Vec<u8>,
}

/// Open a persistent member connection to the current leader and join.
/// Returns (leader_idx, member_conn, epoch, owned). The connection
/// MUST stay open for the member's whole session.
async fn join_on_leader(
    h: &Harness,
    member_name: &str,
    group: &str,
) -> (usize, Member, u64, Vec<(u32, u64)>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let leader = find_leader(h).await.expect("leader found");
        let addr = h.brokers[leader].client_addr.clone();
        if let Some(mut m) = Member::connect(&addr).await {
            if let Some((epoch, owned, st)) = m.join(member_name, group).await {
                if st == DELIVERY_OK {
                    return (leader, m, epoch, owned);
                }
            }
        }
        assert!(Instant::now() < deadline, "join never succeeded");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test]
async fn consumer_state_survives_leader_kill_and_redelivers() {
    let mut h = Harness::start(3).await;
    let leader = find_leader(&h).await.expect("leader");
    let laddr = h.brokers[leader].client_addr.clone();
    for s in 0..3u64 {
        assert_eq!(
            produce(&laddr, 51, s, b"ck", format!("c{s}").as_bytes()).await,
            Some(ACK_COMMITTED)
        );
    }
    let (l0, mut m0, epoch0, owned0) = join_on_leader(&h, "member-a", "g1").await;
    assert!(!owned0.is_empty(), "member-a must own >=1 partition");
    let recs = m0.fetch_any(&owned0, "g1").await;
    assert!(!recs.is_empty(), "records must be fetchable");
    let first = recs[0].clone();
    let (committed, st) = m0.delivery(false, &first, "g1").await.expect("ack reply");
    assert_eq!(st, DELIVERY_OK, "ack must succeed");
    assert!(
        committed > first.offset,
        "committed must advance past acked offset"
    );
    // Kill the leader abruptly; drop its (now dead) member connection.
    h.brokers[l0].kill();
    drop(m0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (l1, mut m1, epoch1, owned1) = join_on_leader(&h, "member-a", "g1").await;
    assert_ne!(l1, l0);
    assert!(
        epoch1 > epoch0,
        "epoch must advance after failover: {epoch1} vs {epoch0}"
    );
    // Stale-generation ack must be fenced on the new leader.
    let mut bogus = first.clone();
    bogus.generation = first.generation.saturating_sub(1);
    if let Some((_, st)) = m1.delivery(false, &bogus, "g1").await {
        assert_eq!(
            st, DELIVERY_STALE_SESSION,
            "stale generation ack must be fenced"
        );
    }
    let recs1 = m1.fetch_any(&owned1, "g1").await;
    assert!(
        !recs1.is_empty(),
        "remaining records must redeliver after failover"
    );
    for r in &recs1 {
        if r.partition == first.partition {
            assert!(
                r.offset > first.offset,
                "acked offset must not redeliver: got {} want > {}",
                r.offset,
                first.offset
            );
        }
    }
    // Heartbeat keeps the session/lease honest on the new leader.
    let hb = m1
        .heartbeat(epoch1, "member-a", "g1")
        .await
        .expect("hb reply");
    assert_eq!(hb.2, DELIVERY_OK);
    let owned1 = if hb.1.is_empty() { owned1 } else { hb.1 };
    // Ack everything delivered on the first returned partition, then
    // that partition must be drained.
    let p = recs1[0].partition;
    let g = owned1
        .iter()
        .find(|(pp, _)| *pp == p)
        .map(|(_, gg)| *gg)
        .unwrap_or(recs1[0].generation);
    for r in &recs1 {
        if r.partition == p {
            let mut rr = r.clone();
            rr.generation = g;
            let (_, st) = m1.delivery(false, &rr, "g1").await.expect("ack reply");
            assert_eq!(st, DELIVERY_OK);
        }
    }
    let (_st, after) = m1.reliable_fetch(p, g, "g1").await.expect("fetch reply");
    assert!(after.is_empty(), "partition must be drained after acks");
    drop(m1);
    h.shutdown_all();
    h.cleanup();
}

#[tokio::test]
async fn dlq_insert_replicates_to_all_nodes_before_resolution() {
    let mut h = Harness::start(3).await;
    let leader = find_leader(&h).await.expect("leader");
    let laddr = h.brokers[leader].client_addr.clone();
    for s in 0..2u64 {
        assert_eq!(
            produce(&laddr, 61, s, b"dk", format!("d{s}").as_bytes()).await,
            Some(ACK_COMMITTED)
        );
    }
    let (_leader, mut m, _epoch, owned) = join_on_leader(&h, "member-dlq", "gdlq").await;
    let first = m.fetch_any(&owned, "gdlq").await;
    assert!(!first.is_empty(), "seeded record must be fetchable");
    let target = first[0].clone();
    let mut dead_lettered = false;
    for _round in 0..12 {
        // Nacked record becomes Retry with backoff; fetch ONLY its
        // partition (fetch_any scans others first and can return a
        // stale batch from a different partition).
        let mut batch = m.fetch_partition(&owned, target.partition, "gdlq").await;
        // Retry-not-before may delay visibility; poll briefly.
        let mut tries = 0;
        while batch.iter().all(|r| r.offset != target.offset) && tries < 60 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            batch = m.fetch_partition(&owned, target.partition, "gdlq").await;
            tries += 1;
        }
        batch.retain(|r| r.offset == target.offset);
        if batch.is_empty() {
            break;
        }
        let d = batch[0].clone();
        let (_c, st) = m.delivery(true, &d, "gdlq").await.expect("nack reply");
        eprintln!(
            "nack round: attempt={} offset={} status={st}",
            d.attempt, d.offset
        );
        if st == DELIVERY_DEAD_LETTERED {
            dead_lettered = true;
            break;
        }
        assert!(
            st == DELIVERY_OK,
            "nack status must be OK or DEAD_LETTERED, got {st}"
        );
    }
    assert!(dead_lettered, "record must dead-letter after max attempts");
    tokio::time::sleep(Duration::from_secs(2)).await;
    for b in &h.brokers {
        let dlq = b.root.join("dead-letter.journal");
        let len = std::fs::metadata(&dlq).map(|mm| mm.len()).unwrap_or(0);
        eprintln!("node {} dlq len={len}", b.id);
        assert!(len > 0, "DLQ journal must replicate to node {}", b.id);
    }
    // Dead-lettered offset must not redeliver.
    let mut redelivered = false;
    for &(p, g) in &owned {
        if let Some((st, recs)) = m.reliable_fetch(p, g, "gdlq").await {
            if st == DELIVERY_OK {
                for r in &recs {
                    if r.partition == target.partition && r.offset == target.offset {
                        redelivered = true;
                    }
                }
            }
        }
    }
    assert!(!redelivered, "dead-lettered record must not redeliver");
    drop(m);
    h.shutdown_all();
    h.cleanup();
}

#[tokio::test]
async fn leave_transfers_ownership_and_fences_old_epoch() {
    let mut h = Harness::start(3).await;
    let (_leader, mut m, epoch_a, owned_a) = join_on_leader(&h, "member-a", "g2").await;
    assert!(!owned_a.is_empty());
    let st = m
        .leave(epoch_a, "member-a", "g2")
        .await
        .expect("leave reply");
    assert_eq!(st, DELIVERY_OK);
    let hb = m
        .heartbeat(epoch_a, "member-a", "g2")
        .await
        .expect("hb reply");
    assert_eq!(
        hb.2, DELIVERY_STALE_SESSION,
        "heartbeat after leave must be fenced"
    );
    drop(m);
    let (_l, m2, _epoch_b, owned_b) = join_on_leader(&h, "member-b", "g2").await;
    assert!(
        !owned_b.is_empty(),
        "member-b must own partitions after transfer"
    );
    drop(m2);
    h.shutdown_all();
    h.cleanup();
}

/// Follower-connected consumer operations must fail closed with an
/// explicit NOT_LEADER status (retryable against the leader), never a
/// generic error and never silently served by local state.
#[tokio::test]
async fn follower_consumer_ops_return_not_leader() {
    let mut h = Harness::start(3).await;
    let leader = find_leader(&h).await.expect("leader");
    for i in 0..3 {
        if i == leader {
            continue;
        }
        let addr = h.brokers[i].client_addr.clone();
        let mut m = Member::connect(&addr).await.expect("follower connection");
        let (_epoch, _owned, st) = m.join("member-x", "g-nl").await.expect("join response");
        assert_eq!(
            st, DELIVERY_NOT_LEADER,
            "join on follower {i} must return NOT_LEADER"
        );
        let (_e2, _o2, st2) = m
            .heartbeat(0, "member-x", "g-nl")
            .await
            .expect("heartbeat response");
        assert_eq!(
            st2, DELIVERY_NOT_LEADER,
            "heartbeat on follower {i} must return NOT_LEADER"
        );
        drop(m);
    }
    h.shutdown_all();
    h.cleanup();
}
