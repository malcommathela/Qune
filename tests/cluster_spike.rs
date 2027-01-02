use qune::cluster::{start_cluster_node, ClusterConfig, ReplRequest, ReplResponse};
use qune::commit::DurableVisibility;
use qune::storage::{LogOffset, PartitionId, SegmentConfig};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "qune-cluster-spike-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

async fn free_addr() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr.to_string()
}

fn seg_config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

async fn wait_leader(nodes: &[(u64, &qune::cluster::ClusterNode)]) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        for (id, node) in nodes {
            if node.is_leader() {
                // Confirm stability: leader must still hold leadership (and
                // no peer also claims it) after a short grace window, so a
                // transient election win does not race the first propose.
                tokio::time::sleep(Duration::from_millis(300)).await;
                let leaders: Vec<u64> = nodes
                    .iter()
                    .filter(|(_, n)| n.is_leader())
                    .map(|(i, _)| *i)
                    .collect();
                if leaders.len() == 1 && leaders[0] == *id {
                    return *id;
                }
            }
        }
        assert!(std::time::Instant::now() < deadline, "no leader elected");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn propose_with_retry(node: &qune::cluster::ClusterNode, req: ReplRequest) -> ReplResponse {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match node.propose(req.clone()).await {
            Ok(r) => return r,
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "propose kept failing: {e}"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

#[tokio::test]
async fn three_node_cluster_replicates_and_fails_over() {
    let roots: Vec<PathBuf> = (0..3)
        .map(|i| temp_root(&format!("node{}", i + 1)))
        .collect();
    let mut peers = BTreeMap::new();
    let mut addrs = Vec::new();
    for id in 1..=3u64 {
        let addr = free_addr().await;
        addrs.push(addr.clone());
        peers.insert(id, addr);
    }
    let mut nodes = Vec::new();
    for (idx, root) in roots.iter().enumerate() {
        let node_id = idx as u64 + 1;
        let node = start_cluster_node(
            ClusterConfig {
                node_id,
                peers: peers.clone(),
                rpc_addr: addrs[idx].clone(),
                root: root.clone(),
                segment_config: seg_config(),
                partition_count: 1,
                metrics: None,
                consumer_config: Default::default(),
            },
            Arc::new(DurableVisibility::new()),
            idx == 0,
        )
        .await
        .unwrap();
        nodes.push(node);
    }
    let leader_id = wait_leader(
        &nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (i as u64 + 1, &**n))
            .collect::<Vec<_>>(),
    )
    .await;
    let leader = &nodes[(leader_id - 1) as usize];
    let response = leader
        .propose(ReplRequest::produce(
            PartitionId(0),
            b"k1".to_vec(),
            b"v1".to_vec(),
            Some((7, 0)),
        ))
        .await
        .unwrap();
    assert_eq!(
        response,
        ReplResponse::Produce {
            sequence: 0,
            offset: 0,
            duplicate: false,
        }
    );
    let response = leader
        .propose(ReplRequest::produce(
            PartitionId(0),
            b"k2".to_vec(),
            b"v2".to_vec(),
            Some((7, 1)),
        ))
        .await
        .unwrap();
    assert_eq!(
        response,
        ReplResponse::Produce {
            sequence: 1,
            offset: 1,
            duplicate: false,
        }
    );
    let duplicate = leader
        .propose(ReplRequest::produce(
            PartitionId(0),
            b"k1".to_vec(),
            b"v1".to_vec(),
            Some((7, 0)),
        ))
        .await
        .unwrap();
    assert_eq!(
        duplicate,
        ReplResponse::Produce {
            sequence: 0,
            offset: 0,
            duplicate: true,
        }
    );
    for node in &nodes {
        assert_eq!(node.applied_watermark().await, Some(1));
        assert_eq!(node.replicated_visible_end(PartitionId(0)).await, 2);
    }

    let mut nodes: Vec<Option<Arc<qune::cluster::ClusterNode>>> =
        nodes.into_iter().map(Some).collect();
    let dead = nodes[(leader_id - 1) as usize].take().unwrap();
    dead.shutdown().await;

    let remaining: Vec<usize> = (0..3).filter(|i| nodes[*i].is_some()).collect();
    let refs: Vec<(u64, &qune::cluster::ClusterNode)> = remaining
        .iter()
        .map(|i| (*i as u64 + 1, &**nodes[*i].as_ref().unwrap()))
        .collect();
    let new_leader_id = wait_leader(&refs).await;
    let new_leader_idx = remaining
        .iter()
        .copied()
        .find(|i| *i as u64 + 1 == new_leader_id)
        .expect("new leader among remaining");
    let new_leader = nodes[new_leader_idx].as_ref().unwrap();
    let response = propose_with_retry(
        new_leader,
        ReplRequest::produce(PartitionId(0), b"k3".to_vec(), b"v3".to_vec(), Some((7, 2))),
    )
    .await;
    assert_eq!(
        response,
        ReplResponse::Produce {
            sequence: 2,
            offset: 2,
            duplicate: false,
        }
    );
    for idx in remaining {
        let node = nodes[idx].as_ref().unwrap();
        assert_eq!(node.applied_watermark().await, Some(2));
        assert_eq!(
            LogOffset(3),
            LogOffset(node.replicated_visible_end(PartitionId(0)).await)
        );
    }
    for node in nodes.iter_mut().flatten() {
        node.shutdown().await;
    }
    for root in &roots {
        let _ = std::fs::remove_dir_all(root);
    }
}
