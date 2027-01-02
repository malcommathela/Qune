pub mod log_store;
pub mod network;
pub mod state_machine;

use crate::consumer::VisibilityBoundary;
use crate::storage::{PartitionId, SegmentConfig};
use openraft::impls::BasicNode;
use openraft::rt::watch::WatchReceiver;
use openraft::Instant;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

openraft::declare_raft_types!(
    pub QuneTypeConfig:
        D = ReplRequest,
        R = ReplResponse,
        NodeId = u64,
);

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ReplRequest {
    Produce {
        partition: u32,
        key: Vec<u8>,
        value: Vec<u8>,
        producer: Option<(u16, u64)>,
    },
    Consumer {
        frame: Vec<u8>,
    },
    Dlq {
        frame: Vec<u8>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ReplResponse {
    Produce {
        sequence: u64,
        offset: u64,
        duplicate: bool,
    },
    Ok,
}

impl std::fmt::Display for ReplRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Produce {
                partition,
                producer,
                ..
            } => {
                write!(f, "Produce(partition={partition}, producer={producer:?})")
            }
            Self::Consumer { .. } => write!(f, "Consumer"),
            Self::Dlq { .. } => write!(f, "Dlq"),
        }
    }
}

impl std::fmt::Display for ReplResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Produce {
                sequence,
                offset,
                duplicate,
            } => write!(
                f,
                "Produce(sequence={sequence}, offset={offset}, duplicate={duplicate})"
            ),
            Self::Ok => write!(f, "Ok"),
        }
    }
}

impl ReplRequest {
    pub fn produce(
        partition: PartitionId,
        key: Vec<u8>,
        value: Vec<u8>,
        producer: Option<(u16, u64)>,
    ) -> Self {
        Self::Produce {
            partition: partition.0,
            key,
            value,
            producer,
        }
    }
}

pub type QuneRaft = openraft::Raft<QuneTypeConfig, state_machine::QuneStateMachine>;

#[derive(Debug)]
pub struct ClusterHealthGate {
    node_id: u64,
    raft: QuneRaft,
    voters: usize,
}

impl ClusterHealthGate {
    pub fn new(node_id: u64, raft: QuneRaft, voters: usize) -> Self {
        Self {
            node_id,
            raft,
            voters,
        }
    }
    pub fn ready(&self) -> bool {
        if self.voters <= 1 {
            return true;
        }
        let m = self.raft.metrics().borrow_watched().clone();
        if m.current_leader != Some(self.node_id) {
            return false;
        }
        match m.last_quorum_acked {
            Some(at) => at.elapsed() < Duration::from_secs(3),
            None => false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub node_id: u64,
    pub peers: BTreeMap<u64, String>,
    pub rpc_addr: String,
    pub root: PathBuf,
    pub segment_config: SegmentConfig,
    pub partition_count: usize,
    pub consumer_config: crate::consumer_coordinator::ConsumerConfig,
    pub metrics: Option<Arc<crate::metrics::Metrics>>,
}

type CoordinatorHolder = Option<(
    (Option<u64>, String),
    Arc<crate::consumer_coordinator::ConsumerCoordinator>,
)>;

pub struct ClusterNode {
    pub raft: QuneRaft,
    pub state_machine: state_machine::QuneStateMachine,
    pub config: ClusterConfig,
    rpc_task: tokio::task::JoinHandle<()>,
    coordinator_holder: tokio::sync::RwLock<CoordinatorHolder>,
    visibility_dyn: Arc<dyn crate::consumer::VisibilityBoundary>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
    #[allow(dead_code)]
    health: Option<Arc<crate::dispatcher::PipelineHealth>>,
}

impl ClusterNode {
    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub fn attach_health(&self, health: Arc<crate::dispatcher::PipelineHealth>) {
        let node_id = self.config.node_id;
        let raft = self.raft.clone();
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
            loop {
                interval.tick().await;
                let (leader, ready) = {
                    let m = raft.metrics().borrow_watched().clone();
                    let leader = m.current_leader == Some(node_id);
                    let quorum = match m.last_quorum_acked {
                        Some(at) => at.elapsed() < std::time::Duration::from_secs(3),
                        None => false,
                    };
                    (leader, leader && quorum)
                };
                if let Some(m) = &metrics {
                    use std::sync::atomic::Ordering::Relaxed;
                    m.cluster_leader.store(u64::from(leader), Relaxed);
                    m.cluster_quorum_available.store(u64::from(ready), Relaxed);
                }
                if ready {
                    health.set_leader_ready(true);
                } else {
                    health.set_leader_ready(false);
                }
            }
        });
    }

    pub async fn propose(&self, request: ReplRequest) -> Result<ReplResponse, String> {
        // Right after an election the Raft core can transiently reject
        // client_write ("has to forward request to: None") before the
        // new leader is fully established. Retrying briefly turns that
        // race into a normal commit instead of killing the dispatcher
        // coordinator (which would drop the producer reply and burn
        // the producer sequence). Bounded: ~5s, then surface the error.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match self.raft.client_write(request.clone()).await {
                Ok(response) => return Ok(response.data),
                Err(e) => {
                    if attempt == 1 {
                        tracing::debug!(attempt, error = %e, "propose client_write failed, retrying");
                    }
                    if tokio::time::Instant::now() >= deadline {
                        if let Some(m) = &self.metrics {
                            m.inc(&m.cluster_propose_errors);
                        }
                        return Err(e.to_string());
                    }
                    let backoff = Duration::from_millis(50u64 << attempt.min(4));
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }

    pub async fn replicated_visible_end(&self, partition: PartitionId) -> u64 {
        self.state_machine.replicated_visible_end(partition).await
    }

    pub fn quorum_available(&self) -> bool {
        if !self.is_leader() {
            return false;
        }
        if self.config.peers.len() <= 1 {
            return true;
        }
        match self.raft.metrics().borrow_watched().last_quorum_acked {
            Some(acked_at) => acked_at.elapsed() < Duration::from_secs(3),
            None => false,
        }
    }

    pub async fn applied_watermark(&self) -> Option<u64> {
        self.state_machine.applied_watermark().await
    }

    pub async fn shutdown(&self) {
        self.rpc_task.abort();
        let _ = self.raft.shutdown().await;
    }

    fn spawn_expiry_ticker(
        self: &Arc<Self>,
        coordinator: &Arc<crate::consumer_coordinator::ConsumerCoordinator>,
    ) {
        let weak_node = Arc::downgrade(self);
        let weak_coordinator = Arc::downgrade(coordinator);
        let lease_ms = self.config.consumer_config.member_lease_ms;
        let interval = Duration::from_millis((lease_ms / 2).clamp(100, 5000));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(node) = weak_node.upgrade() else {
                    break;
                };
                if !node.is_leader() {
                    break;
                }
                let Some(coordinator) = weak_coordinator.upgrade() else {
                    break;
                };
                let _ = coordinator.expire_all().await;
            }
        });
    }

    pub async fn coordinator(
        self: &Arc<Self>,
    ) -> Option<Arc<crate::consumer_coordinator::ConsumerCoordinator>> {
        if !self.is_leader() {
            *self.coordinator_holder.write().await = None;
            return None;
        }
        let key = (
            self.leader_id(),
            format!("{:?}", self.raft.metrics().borrow_watched().current_term),
        );
        let mut holder = self.coordinator_holder.write().await;
        if let Some((loaded_key, coordinator)) = holder.as_ref() {
            if *loaded_key == key {
                return Some(coordinator.clone());
            }
        }
        *holder = None;
        let coordinator = crate::consumer_coordinator::ConsumerCoordinator::open(
            &self.config.root,
            self.config.segment_config,
            self.visibility_dyn.clone(),
            self.config.consumer_config,
            Arc::new(crate::consumer_coordinator::SystemClock),
            None,
        )
        .await
        .ok()?;
        let coordinator = Arc::new(coordinator);
        let hook: Arc<dyn crate::consumer_coordinator::ReplicationHook> = self.clone();
        coordinator.set_replication_hook(Some(hook)).await;
        *holder = Some((key, coordinator.clone()));
        drop(holder);
        self.spawn_expiry_ticker(&coordinator);
        Some(coordinator)
    }
}

impl crate::consumer_coordinator::ReplicationHook for ClusterNode {
    fn replicate<'a>(
        &'a self,
        frame: crate::consumer_coordinator::ReplicatedFrame,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(), crate::consumer_coordinator::CoordinatorError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let request = match frame {
                crate::consumer_coordinator::ReplicatedFrame::Consumer(bytes) => {
                    ReplRequest::Consumer { frame: bytes }
                }
                crate::consumer_coordinator::ReplicatedFrame::Dlq(bytes) => {
                    ReplRequest::Dlq { frame: bytes }
                }
            };
            self.propose(request).await.map(|_| ()).map_err(|e| {
                crate::consumer_coordinator::CoordinatorError::Storage(
                    crate::storage::StorageError::Io(std::io::Error::other(e)),
                )
            })
        })
    }
}

impl crate::dispatcher::ProduceReplicator for ClusterNode {
    fn replicate<'a>(
        &'a self,
        work: crate::dispatcher::ProduceWork,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::dispatcher::ReplicatedProduce,
                        crate::storage::StorageError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let request = ReplRequest::produce(
                crate::storage::PartitionId(work.partition.0),
                work.key,
                work.value,
                work.producer,
            );
            let response = self
                .propose(request)
                .await
                .map_err(|e| crate::storage::StorageError::Io(std::io::Error::other(e)))?;
            match response {
                ReplResponse::Produce {
                    sequence,
                    offset,
                    duplicate,
                } => Ok(crate::dispatcher::ReplicatedProduce {
                    sequence,
                    offset: crate::storage::LogOffset(offset),
                    duplicate,
                }),
                ReplResponse::Ok => Err(crate::storage::StorageError::Io(std::io::Error::other(
                    "unexpected replication response",
                ))),
            }
        })
    }
}

pub async fn start_cluster_node(
    config: ClusterConfig,
    visibility: Arc<crate::commit::DurableVisibility>,
    initialize: bool,
) -> Result<Arc<ClusterNode>, Box<dyn std::error::Error + Send + Sync>> {
    if config.node_id == 0 {
        return Err(Box::new(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cluster node_id must be non-zero",
        )));
    }
    if !config.peers.contains_key(&config.node_id) {
        return Err(Box::new(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cluster peers must contain node_id with its rpc address",
        )));
    }
    if config.peers.len() > 1 && config.peers.len().is_multiple_of(2) {
        return Err(Box::new(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cluster voter count must be odd (3 recommended)",
        )));
    }
    let visibility_dyn: Arc<dyn VisibilityBoundary> = visibility.clone();
    let state_machine = state_machine::QuneStateMachine::open(
        &config.root,
        config.segment_config,
        config.partition_count,
        visibility,
    )
    .await?;
    let log_store = log_store::FileLogStore::open(&config.root).await?;
    let factory = network::TcpNetworkFactory::new(config.peers.clone());
    let raft_config = Arc::new(openraft::Config {
        heartbeat_interval: 500,
        election_timeout_min: 1200,
        election_timeout_max: 2400,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(1000),
        max_in_snapshot_log_to_keep: 100,
        // A re-elected leader may legitimately overwrite uncommitted
        // entries a snapshot purged on the old leader; without this,
        // OpenRaft 0.10 panics ("follower log reversion is not
        // allowed") and RaftCore dies process-wide. Committed/purged
        // entries are never reverted by the engine when this is on;
        // it only permits conflicting uncommitted suffix replacement.
        allow_log_reversion: Some(true),
        ..Default::default()
    });
    let raft = QuneRaft::new(
        config.node_id,
        raft_config,
        factory,
        log_store,
        state_machine.clone(),
    )
    .await
    .map_err(|e| io::Error::other(e.to_string()))?;
    let rpc_task = network::spawn_rpc_server(raft.clone(), &config.rpc_addr).await?;
    if initialize {
        let members: BTreeMap<u64, BasicNode> = config
            .peers
            .iter()
            .map(|(id, addr)| (*id, BasicNode::new(addr.clone())))
            .collect();
        raft.initialize(members)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
    }
    let node_metrics = config.metrics.clone();
    Ok(Arc::new(ClusterNode {
        raft,
        state_machine,
        config,
        rpc_task,
        coordinator_holder: tokio::sync::RwLock::new(None),
        visibility_dyn,
        metrics: node_metrics,
        health: None,
    }))
}

pub fn visibility_arc(
    visibility: &Arc<crate::commit::DurableVisibility>,
) -> Arc<dyn VisibilityBoundary> {
    visibility.clone()
}
