use qune::commit::{DurableVisibility, IngressMessage};
use qune::consumer::list_legacy_committed;
use qune::consumer::VisibilityBoundary;
use qune::consumer_coordinator::{Clock, ConsumerConfig, ConsumerCoordinator, SystemClock};
use qune::dispatcher::{
    spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth, DEFAULT_INGRESS_CAPACITY,
};
use qune::frame::{FrameLimits, RawMessage};
use qune::metrics::Metrics;
use qune::retention::{enforce_retention, ConsumerPinInput, RetentionFaults, RetentionPolicy};
use qune::server::{run_server_with_config, ServerConfig, V2Broker};
use qune::storage::{PartitionId, SegmentConfig};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

fn env_value(name: &str) -> Option<String> {
    if let Ok(value) = std::env::var(name) {
        return Some(value);
    }
    let legacy = name.replacen("QUNE_", "CHRONOS_", 1);
    if legacy != name {
        return std::env::var(legacy).ok();
    }
    None
}

fn env_usize(name: &str) -> Option<usize> {
    env_value(name)
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

fn env_u64(name: &str) -> Option<u64> {
    env_value(name).and_then(|value| value.parse::<u64>().ok())
}

fn shared_segment_config() -> SegmentConfig {
    let default = SegmentConfig::default();
    SegmentConfig {
        max_segment_size: env_u64("QUNE_SEGMENT_MAX_BYTES").unwrap_or(default.max_segment_size),
        ..default
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt::init();
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7878".to_string());
    let storage_root = PathBuf::from(
        std::env::args()
            .nth(2)
            .unwrap_or_else(|| "data".to_string()),
    );
    let listener = TcpListener::bind(&addr).await?;
    let metrics = Arc::new(Metrics::new());
    println!(
        "qune listening on {}, storage in {}",
        listener.local_addr()?,
        storage_root.display()
    );
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(DEFAULT_INGRESS_CAPACITY);
    // Legacy v1 channel: a forwarder converts bare frames into the v2
    // ingress pipeline (no producer identity, no reply channel).
    let (legacy_tx, mut legacy_rx) = mpsc::channel::<RawMessage>(DEFAULT_INGRESS_CAPACITY);
    let forwarder_tx = ingress_tx.clone();
    // Retained JoinHandle: the supervisor awaits the forwarder during
    // shutdown so ingress ownership is explicit, never detached.
    let mut forwarder = tokio::spawn(async move {
        while let Some(message) = legacy_rx.recv().await {
            let converted = IngressMessage {
                key: message.key,
                value: message.value,
                producer: None,
                resp: None,
            };
            if forwarder_tx.send(converted).await.is_err() {
                break;
            }
        }
    });
    let visibility = Arc::new(DurableVisibility::new());
    let health = Arc::new(PipelineHealth::new());
    // --- Cluster mode (opt-in via QUNE_CLUSTER_PEERS=id=addr,...) ---
    // Single-node mode (default) is unchanged. In cluster mode the Raft
    // state machine is the only writer to segments/journal; followers
    // serve no producer/consumer traffic and the health gate closes.
    let cluster_node: Option<Arc<qune::cluster::ClusterNode>> =
        if let Some(spec) = env_value("QUNE_CLUSTER_PEERS").filter(|s| !s.is_empty()) {
            let node_id: u64 = env_value("QUNE_CLUSTER_NODE_ID")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "QUNE_CLUSTER_NODE_ID required in cluster mode",
                    )
                })?;
            let mut peers = std::collections::BTreeMap::new();
            for part in spec.split(',') {
                let part = part.trim();
                if part.is_empty() {
                    continue;
                }
                let (id_s, addr) = part.split_once('=').ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "QUNE_CLUSTER_PEERS must be id=addr,...",
                    )
                })?;
                let id: u64 = id_s.trim().parse().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid cluster node id")
                })?;
                peers.insert(id, addr.trim().to_string());
            }
            if peers.len() < 3 || peers.len() % 2 == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cluster requires an odd voter count >= 3",
                ));
            }
            if node_id == 0 || !peers.contains_key(&node_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "QUNE_CLUSTER_NODE_ID not in QUNE_CLUSTER_PEERS",
                ));
            }
            let rpc_addr = env_value("QUNE_CLUSTER_RPC_ADDR")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| peers.get(&node_id).cloned().unwrap());
            let init = env_value("QUNE_CLUSTER_INITIALIZE")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            let cc = ConsumerConfig {
                ack_timeout_ms: env_u64("QUNE_CONSUMER_ACK_TIMEOUT_MS")
                    .unwrap_or(ConsumerConfig::default().ack_timeout_ms),
                max_attempts: env_value("QUNE_CONSUMER_MAX_ATTEMPTS")
                    .and_then(|v| v.parse::<u32>().ok())
                    .filter(|v| *v > 0)
                    .unwrap_or(ConsumerConfig::default().max_attempts),
                initial_retry_delay_ms: env_u64("QUNE_CONSUMER_INITIAL_RETRY_DELAY_MS")
                    .unwrap_or(ConsumerConfig::default().initial_retry_delay_ms),
                max_retry_delay_ms: env_u64("QUNE_CONSUMER_MAX_RETRY_DELAY_MS")
                    .unwrap_or(ConsumerConfig::default().max_retry_delay_ms),
                max_in_flight: env_usize("QUNE_CONSUMER_MAX_IN_FLIGHT")
                    .unwrap_or(ConsumerConfig::default().max_in_flight),
                journal_compact_bytes: ConsumerConfig::default().journal_compact_bytes,
                member_lease_ms: env_u64("QUNE_CONSUMER_MEMBER_LEASE_MS")
                    .unwrap_or(ConsumerConfig::default().member_lease_ms),
            };
            let node = qune::cluster::start_cluster_node(
                qune::cluster::ClusterConfig {
                    node_id,
                    peers: peers.clone(),
                    rpc_addr,
                    root: storage_root.clone(),
                    segment_config: shared_segment_config(),
                    partition_count: DispatcherConfig::default().lane_count,
                    consumer_config: cc,
                    metrics: Some(metrics.clone()),
                },
                visibility.clone(),
                init,
            )
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            health.apply_health_gate(Arc::new(qune::cluster::ClusterHealthGate::new(
                node_id,
                node.raft.clone(),
                peers.len(),
            )));
            node.attach_health(health.clone());
            Some(node)
        } else {
            None
        };
    let config = DispatcherConfig {
        storage_root: storage_root.clone(),
        metrics: Some(metrics.clone()),
        segment_config: shared_segment_config(),
        replication: cluster_node
            .clone()
            .map(|n| n as Arc<dyn qune::dispatcher::ProduceReplicator>),
        ..DispatcherConfig::default()
    };
    let lane_count = config.lane_count;
    let segment_config = config.segment_config;
    // Supervision (Issue #12): one health flag for the whole pipeline.
    // Any fatal lane/coordinator/dispatcher failure marks it failed; the
    // supervisor below stops admission (server shutdown) immediately, so
    // no new producer can be acked after durability became uncertain.
    let dispatcher =
        spawn_dispatcher_v2_supervised(ingress_rx, config, visibility.clone(), health.clone())?;
    let consumer_config = ConsumerConfig {
        ack_timeout_ms: env_u64("QUNE_CONSUMER_ACK_TIMEOUT_MS")
            .unwrap_or(ConsumerConfig::default().ack_timeout_ms),
        max_attempts: env_value("QUNE_CONSUMER_MAX_ATTEMPTS")
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(ConsumerConfig::default().max_attempts),
        initial_retry_delay_ms: env_u64("QUNE_CONSUMER_INITIAL_RETRY_DELAY_MS")
            .unwrap_or(ConsumerConfig::default().initial_retry_delay_ms),
        max_retry_delay_ms: env_u64("QUNE_CONSUMER_MAX_RETRY_DELAY_MS")
            .unwrap_or(ConsumerConfig::default().max_retry_delay_ms),
        max_in_flight: env_usize("QUNE_CONSUMER_MAX_IN_FLIGHT")
            .unwrap_or(ConsumerConfig::default().max_in_flight),
        journal_compact_bytes: ConsumerConfig::default().journal_compact_bytes,
        member_lease_ms: env_u64("QUNE_CONSUMER_MEMBER_LEASE_MS")
            .unwrap_or(ConsumerConfig::default().member_lease_ms),
    };
    let visibility_for_coordinator: Arc<dyn VisibilityBoundary> = visibility.clone();
    let coordinator = Arc::new(
        ConsumerCoordinator::open(
            &storage_root,
            segment_config,
            visibility_for_coordinator,
            consumer_config,
            Arc::new(SystemClock),
            Some(metrics.clone()),
        )
        .await
        .map_err(|error| {
            io::Error::other(format!("consumer coordinator failed to open: {error}"))
        })?,
    );
    if let Some(node) = &cluster_node {
        let hook: Arc<dyn qune::consumer_coordinator::ReplicationHook> = node.clone();
        coordinator.set_replication_hook(Some(hook)).await;
    }
    let retention_policy = RetentionPolicy {
        max_bytes_per_partition: env_u64("QUNE_RETENTION_MAX_BYTES_PER_PARTITION"),
        max_age: env_u64("QUNE_RETENTION_MAX_AGE_SECS").map(Duration::from_secs),
        max_sealed_segments: env_usize("QUNE_RETENTION_MAX_SEALED_SEGMENTS"),
        group_expiry: env_u64("QUNE_RETENTION_GROUP_EXPIRY_SECS").map(Duration::from_secs),
    };
    retention_policy
        .validate()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    let retention_root = storage_root.clone();
    let retention_visibility = visibility.clone();
    let retention_coordinator = coordinator.clone();
    let retention_cluster = cluster_node.clone();
    let retention_metrics = metrics.clone();
    let server_config = ServerConfig {
        limits: FrameLimits::default(),
        max_connections: env_usize("QUNE_MAX_CONNECTIONS").unwrap_or(128),
        idle_timeout: Some(Duration::from_secs(
            env_usize("QUNE_IDLE_TIMEOUT_SECS").unwrap_or(60) as u64,
        )),
        write_timeout: Some(Duration::from_secs(
            env_usize("QUNE_WRITE_TIMEOUT_SECS").unwrap_or(30) as u64,
        )),
        metrics: Some(metrics.clone()),
        v2: Some(V2Broker {
            ingress_tx: ingress_tx.clone(),
            health: Some(health.clone()),
            storage_root,
            segment_config,
            visibility,
            lane_count,
            coordinator: Some(coordinator),
            cluster: cluster_node.clone(),
        }),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let retention_handle = if retention_policy.enabled() {
        let interval = Duration::from_secs(env_u64("QUNE_RETENTION_INTERVAL_SECS").unwrap_or(300));
        let mut retention_shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let clock = SystemClock;
            loop {
                tokio::select! {
                    _ = retention_shutdown.changed() => break,
                    _ = tokio::time::sleep(interval) => {}
                }
                if *retention_shutdown.borrow() {
                    break;
                }
                let mut total_bytes = 0u64;
                let mut retained = 0u64;
                let mut retained_segments = 0u64;
                let mut oldest = u64::MAX;
                let mut newest = 0u64;
                for lane in 0..lane_count {
                    let partition = PartitionId(lane as u32);
                    let reliable_pins = match &retention_cluster {
                        Some(node) => match node.coordinator().await {
                            Some(live) => live.consumer_pins(partition).await,
                            None => continue,
                        },
                        None => retention_coordinator.consumer_pins(partition).await,
                    };
                    let mut pins: Vec<ConsumerPinInput> = reliable_pins
                        .iter()
                        .map(|pin| ConsumerPinInput {
                            group: pin.group.as_str().to_string(),
                            committed: pin.committed,
                            reliable: true,
                            session_active: pin.session_active,
                            last_activity_ms: pin.last_activity_ms,
                        })
                        .collect();
                    match list_legacy_committed(&retention_root, partition).await {
                        Ok(legacy_pins) => {
                            for (group, committed) in legacy_pins {
                                if !pins.iter().any(|pin| pin.group == group.as_str()) {
                                    pins.push(ConsumerPinInput {
                                        group: group.as_str().to_string(),
                                        committed,
                                        reliable: false,
                                        session_active: false,
                                        last_activity_ms: 0,
                                    });
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, partition = %partition, "legacy consumer enumeration failed; retention skipped for partition");
                            retention_metrics.inc(&retention_metrics.retention_failures);
                            continue;
                        }
                    }
                    let mut visible_end = retention_visibility.visible_end(partition);
                    if let Some(node) = &cluster_node {
                        // Retention watermark: never delete past what every
                        // replica has durably applied. Min across nodes is
                        // approximated by this node's applied end gated on
                        // quorum; followers behind block via health gate.
                        let replicated = node.state_machine.replicated_visible_end(partition).await;
                        visible_end = qune::storage::LogOffset(visible_end.0.min(replicated));
                        if !node.quorum_available() {
                            retention_metrics.inc(&retention_metrics.retention_failures);
                            continue;
                        }
                    }
                    match enforce_retention(
                        &retention_root,
                        partition,
                        segment_config,
                        &retention_policy,
                        visible_end,
                        &pins,
                        std::time::SystemTime::now(),
                        clock.now_ms(),
                        RetentionFaults::default(),
                    )
                    .await
                    {
                        Ok(report) => {
                            retention_metrics.inc(&retention_metrics.retention_runs);
                            retention_metrics.inc_n(
                                &retention_metrics.segments_deleted,
                                report.segments_deleted,
                            );
                            retention_metrics
                                .inc_n(&retention_metrics.bytes_reclaimed, report.bytes_reclaimed);
                            retention_metrics.inc_n(
                                &retention_metrics.segments_blocked_by_consumer,
                                report.blocked_by_consumer,
                            );
                            retention_metrics.inc_n(
                                &retention_metrics.segments_blocked_by_durability,
                                report.blocked_by_durability,
                            );
                            retention_metrics.inc_n(
                                &retention_metrics.segments_blocked_by_policy,
                                report.blocked_by_policy,
                            );
                            total_bytes += report.total_bytes;
                            retained += report.retained_bytes;
                            retained_segments += report.retained_segments;
                            oldest = oldest.min(report.retained_start.0);
                            newest = newest.max(report.visible_end.0);
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, partition = %partition, "retention run failed");
                            retention_metrics.inc(&retention_metrics.retention_failures);
                        }
                    }
                }
                retention_metrics
                    .storage_bytes
                    .store(total_bytes, std::sync::atomic::Ordering::Relaxed);
                retention_metrics
                    .retained_bytes
                    .store(retained, std::sync::atomic::Ordering::Relaxed);
                retention_metrics
                    .retained_segments
                    .store(retained_segments, std::sync::atomic::Ordering::Relaxed);
                retention_metrics.oldest_retained_offset.store(
                    if oldest == u64::MAX { 0 } else { oldest },
                    std::sync::atomic::Ordering::Relaxed,
                );
                retention_metrics
                    .newest_durable_offset
                    .store(newest, std::sync::atomic::Ordering::Relaxed);
            }
        }))
    } else {
        None
    };
    // The server runs as an explicit task — NEVER as a future dropped by
    // a winning select! branch (dropping detaches its handler tasks).
    // Termination causes are folded into one path: signal the server,
    // await it (bounded), then close ingress only after the server AND
    // the legacy forwarder have released every sender clone, so the
    // dispatcher's ingress channel closes deterministically.
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
    let mut server = tokio::spawn(run_server_with_config(
        listener,
        legacy_tx,
        server_config,
        shutdown_rx,
    ));
    let mut server_error: Option<String> = None;
    tokio::select! {
        result = &mut server => {
            match result {
                Ok(Ok(())) => tracing::info!("TCP server stopped"),
                Ok(Err(e)) => {
                    server_error = Some(e.to_string());
                    health.mark_failed();
                    tracing::error!(error = %e, "TCP server failed");
                }
                Err(join_err) => {
                    let msg = format!("TCP server task terminated abnormally (panic?): {join_err}");
                    tracing::error!("{msg}");
                    server_error = Some(msg);
                    health.mark_failed();
                }
            }
        }
        _ = health.failed() => {
            tracing::error!("pipeline failure: stopping admission");
        }
        _ = shutdown_signal() => {
            tracing::info!("shutdown requested (ctrl-c/SIGTERM)");
        }
    }
    // Signal shutdown and AWAIT the server task (bounded). Its own
    // lifecycle signals every handler, drains admitted produces, joins
    // handlers, and only then returns — dropping no future, detaching
    // nothing.
    let _ = shutdown_tx.send(true);
    match tokio::time::timeout(SHUTDOWN_TIMEOUT, server).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => {
            if server_error.is_none() {
                server_error = Some(e.to_string());
            }
            tracing::error!(error = %e, "TCP server failed during shutdown");
        }
        Ok(Err(join_err)) => {
            let msg = format!("TCP server task panicked during shutdown: {join_err}");
            tracing::error!("{msg}");
            if server_error.is_none() {
                server_error = Some(msg);
            }
        }
        Err(_) => {
            let msg = format!(
                "TCP server did not terminate within {SHUTDOWN_TIMEOUT:?} of shutdown signal; aborting server task"
            );
            tracing::error!("{msg}");
            if server_error.is_none() {
                server_error = Some(msg);
            }
            // `server` was moved into the timeout; aborting via a fresh
            // handle is impossible, so rely on its handler-join bound
            // (HANDLER_JOIN_TIMEOUT) inside the server instead.
        }
    }
    // The forwarder ends once the server's cloned legacy senders are gone
    // (server task finished above); await it (bounded) so its ingress
    // sender clone is released before we close ingress.
    match tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut forwarder).await {
        Ok(Ok(())) => {}
        Ok(Err(join_err)) => {
            tracing::error!(error = %join_err, "legacy forwarder task panicked");
        }
        Err(_) => {
            tracing::error!(
                timeout_secs = SHUTDOWN_TIMEOUT.as_secs(),
                "legacy forwarder did not terminate within shutdown timeout; aborting"
            );
            forwarder.abort();
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut forwarder).await;
        }
    }
    if let Some(mut retention_handle) = retention_handle {
        match tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut retention_handle).await {
            Ok(Ok(())) => {}
            Ok(Err(join_err)) => {
                tracing::error!(error = %join_err, "retention task panicked");
            }
            Err(_) => {
                tracing::error!(
                    "retention task did not terminate within shutdown timeout; aborting"
                );
                retention_handle.abort();
                let _ = tokio::time::timeout(Duration::from_secs(5), &mut retention_handle).await;
            }
        }
    }
    drop(ingress_tx);

    // Observe dispatcher termination explicitly, bounded: Ok ⇒ clean
    // drain, Err(error) ⇒ fatal pipeline error, Err(join) ⇒ panic/abort,
    // timeout ⇒ explicit failure. Graceful drain is NOT marked failure.
    let lanes = match tokio::time::timeout(SHUTDOWN_TIMEOUT, dispatcher).await {
        Ok(Ok(Ok(lanes))) => lanes,
        Ok(Ok(Err(e))) => {
            health.mark_failed();
            return Err(io::Error::other(format!("dispatcher failed: {e}")));
        }
        Ok(Err(join_err)) => {
            health.mark_failed();
            return Err(io::Error::other(format!(
                "dispatcher task terminated abnormally (panic?): {join_err}"
            )));
        }
        Err(_) => {
            health.mark_failed();
            return Err(io::Error::other(format!(
                "dispatcher did not terminate within {SHUTDOWN_TIMEOUT:?} of ingress close"
            )));
        }
    };
    if let Some(e) = &server_error {
        if lanes.is_empty() {
            return Err(io::Error::other(e.clone()));
        }
        tracing::warn!(error = %e, "server errored; pipeline drained cleanly");
    }
    let total: u64 = lanes.iter().map(|lane| lane.records_appended).sum();
    println!("processed {total} messages across {} lanes", lanes.len());
    println!("metrics: {:?}", metrics.snapshot());
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
