//! Cluster-mode benchmark (Phase 2, #28): 3-node in-process OpenRaft
//! cluster, closed-loop sequential producer through ClusterNode::propose
//! (every ACK waits for majority commit + state-machine apply — the
//! worst case for Raft latency). Reports throughput, p50/p95/p99,
//! replication convergence, and failover recovery time.
//!
//! Run: cargo run --release --bin cluster_bench -- [records]
//! Default 1000 records. Compare against the single-node bench
//! (benches/v2_production_bench.rs) on the same machine; both are
//! recorded in docs/REPLICATION.md. In-process nodes share one CPU, so
//! treat CPU/memory numbers as directional only.
use qune::cluster::{start_cluster_node, ClusterConfig, ReplRequest};
use qune::commit::DurableVisibility;
use qune::storage::{PartitionId, SegmentConfig};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn free_addr() -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a.to_string()
}

fn seg() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 1 << 20,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

fn pct(mut v: Vec<Duration>, p: f64) -> Duration {
    if v.is_empty() {
        return Duration::ZERO;
    }
    v.sort();
    let i = ((p * (v.len() - 1) as f64).ceil() as usize).min(v.len() - 1);
    v[i]
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let n: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let base = std::env::temp_dir().join(format!("qune-cluster-bench-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&base).await;
    tokio::fs::create_dir_all(&base).await.unwrap();
    let mut peers: BTreeMap<u64, String> = BTreeMap::new();
    for id in 1..=3u64 {
        peers.insert(id, free_addr().await);
    }
    let mut nodes: Vec<(u64, Arc<qune::cluster::ClusterNode>)> = Vec::new();
    for id in 1..=3u64 {
        let cfg = ClusterConfig {
            node_id: id,
            root: base.join(format!("n{}", id)),
            rpc_addr: peers[&id].clone(),
            peers: peers.clone(),
            segment_config: seg(),
            partition_count: 4,
            metrics: None,
            consumer_config: Default::default(),
        };
        let vis = Arc::new(DurableVisibility::new());
        let node = start_cluster_node(cfg, vis, id == 1)
            .await
            .expect("node start");
        nodes.push((id, node));
    }
    let t_elect = Instant::now();
    let leader = loop {
        let ls: Vec<u64> = nodes
            .iter()
            .filter(|(_, nd)| nd.is_leader())
            .map(|(i, _)| *i)
            .collect();
        if ls.len() == 1 {
            break ls[0];
        }
        assert!(t_elect.elapsed() < Duration::from_secs(30), "no leader");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let leader_node = nodes.iter().find(|(i, _)| *i == leader).unwrap().1.clone();
    for s in 0..10u64 {
        let _ = leader_node
            .propose(ReplRequest::produce(
                PartitionId(0),
                b"k".to_vec(),
                format!("w{}", s).into_bytes(),
                Some((999, s)),
            ))
            .await
            .expect("warmup");
    }
    let t_first = Instant::now();
    let mut lats = Vec::with_capacity(n as usize);
    let mut seq = 10u64;
    let mut errors = 0u64;
    for i in 0..n {
        let t0 = Instant::now();
        match leader_node
            .propose(ReplRequest::produce(
                PartitionId((i % 4) as u32),
                b"bench-key".to_vec(),
                format!("v{}", seq).into_bytes(),
                Some((999, seq)),
            ))
            .await
        {
            Ok(_) => {
                seq += 1;
            }
            Err(e) => {
                eprintln!("produce {} failed: {}", i, e);
                errors += 1;
                seq += 1;
            }
        }
        lats.push(t0.elapsed());
    }
    let total = t_first.elapsed();
    println!(
        "records={} errors={} elapsed={:?} throughput={:.0} rec/s",
        n,
        errors,
        total,
        n as f64 / total.as_secs_f64()
    );
    println!(
        "p50={:?} p95={:?} p99={:?} max={:?}",
        pct(lats.clone(), 0.50),
        pct(lats.clone(), 0.95),
        pct(lats.clone(), 0.99),
        lats.iter().max().copied().unwrap_or_default()
    );
    let t_lag = Instant::now();
    loop {
        let mut wms = Vec::new();
        for (_, nd) in &nodes {
            wms.push(nd.applied_watermark().await);
        }
        if wms.iter().all(|w| *w == wms[0] && w.is_some()) {
            break;
        }
        assert!(
            t_lag.elapsed() < Duration::from_secs(30),
            "watermarks diverged: {:?}",
            wms
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!("replication_converge={:?}", t_lag.elapsed());
    let leader_idx = nodes.iter().position(|(i, _)| *i == leader).unwrap();
    let (lid, lnode) = nodes.remove(leader_idx);
    let t_fail = Instant::now();
    lnode.shutdown().await;
    drop(lnode);
    let mut recovered: Option<Duration> = None;
    for _round in 0..300 {
        let cand: Vec<Arc<qune::cluster::ClusterNode>> = nodes
            .iter()
            .filter(|(_, nd)| nd.is_leader())
            .map(|(_, nd)| nd.clone())
            .collect();
        if cand.len() == 1
            && cand[0]
                .propose(ReplRequest::produce(
                    PartitionId(0),
                    b"recovery".to_vec(),
                    b"r".to_vec(),
                    Some((998, 0)),
                ))
                .await
                .is_ok()
        {
            recovered = Some(t_fail.elapsed());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("failover_recovery={:?} (old leader {})", recovered, lid);
    for (_, nd) in &nodes {
        nd.shutdown().await;
    }
    let _ = tokio::fs::remove_dir_all(&base).await;
}
