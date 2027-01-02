use crate::commit::{DurableVisibility, IngressAck, IngressMessage};
use crate::consumer::{load_committed, persist_committed, GroupId, VisibilityBoundary};
use crate::consumer_coordinator::{ConsumerCoordinator, CoordinatorError, MemberId};
use crate::frame::{read_frame, FrameError, FrameLimits, RawMessage};
use crate::metrics::Metrics;
use crate::netproto::{
    encode_delivery_response, encode_group_response, encode_group_response_v2, encode_join_ack,
    encode_produce_ack, parse_commit, parse_delivery_ack, parse_delivery_nack, parse_fetch,
    parse_heartbeat, parse_join_group, parse_join_group_v2, parse_produce, parse_reliable_fetch,
    read_v2_frame, ProduceAck, ACK_ERROR, DELIVERY_DEAD_LETTERED, DELIVERY_DUPLICATE,
    DELIVERY_ERROR, DELIVERY_INVALID, DELIVERY_NOT_LEADER, DELIVERY_OFFSET_EXPIRED, DELIVERY_OK,
    DELIVERY_STALE_SESSION, MAX_V2_BODY, OP_COMMIT_OFFSET, OP_DELIVERY_ACK,
    OP_DELIVERY_ACK_RESPONSE, OP_DELIVERY_NACK, OP_DELIVERY_NACK_RESPONSE, OP_FETCH, OP_HEARTBEAT,
    OP_HEARTBEAT_RESPONSE, OP_JOIN_GROUP, OP_JOIN_GROUP_V2, OP_JOIN_GROUP_V2_RESPONSE,
    OP_LEAVE_GROUP, OP_LEAVE_GROUP_RESPONSE, OP_PRODUCE, OP_RELIABLE_FETCH,
    OP_RELIABLE_FETCH_RESPONSE,
};
use crate::storage::{LogOffset, LogReader, PartitionId, SegmentConfig};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinHandle;

#[derive(Clone)]
pub struct ServerConfig {
    pub limits: FrameLimits,
    pub max_connections: usize,
    pub idle_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
    pub metrics: Option<Arc<Metrics>>,
    /// Enables protocol v2 (produce acks / fetch / commit over TCP) when
    /// present. `None` keeps the legacy fire-and-forget v1 behaviour.
    pub v2: Option<V2Broker>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            limits: FrameLimits::default(),
            max_connections: 128,
            idle_timeout: None,
            write_timeout: None,
            metrics: None,
            v2: None,
        }
    }
}

/// Shared state for protocol v2 connections.
#[derive(Clone)]
pub struct V2Broker {
    pub ingress_tx: mpsc::Sender<IngressMessage>,
    pub storage_root: PathBuf,
    pub segment_config: SegmentConfig,
    pub visibility: Arc<DurableVisibility>,
    pub lane_count: usize,
    /// Pipeline health: when failed, produce admission is refused
    /// (error ack, never a success ack) instead of queueing work whose
    /// durability is uncertain. `None` = always admit (tests/legacy).
    pub health: Option<Arc<crate::dispatcher::PipelineHealth>>,
    pub coordinator: Option<Arc<ConsumerCoordinator>>,
    pub cluster: Option<Arc<crate::cluster::ClusterNode>>,
}

async fn write_bounded<W>(writer: &mut W, bytes: &[u8], timeout: Option<Duration>) -> bool
where
    W: AsyncWriteExt + Unpin,
{
    match timeout {
        Some(d) => tokio::time::timeout(d, writer.write_all(bytes))
            .await
            .map(|r| r.is_ok())
            .unwrap_or(false),
        None => writer.write_all(bytes).await.is_ok(),
    }
}

fn no_coordinator_status(broker: &V2Broker) -> u8 {
    if broker.cluster.is_some() {
        DELIVERY_NOT_LEADER
    } else {
        DELIVERY_ERROR
    }
}

pub async fn broker_coordinator(broker: &V2Broker) -> Option<Arc<ConsumerCoordinator>> {
    if let Some(cluster) = &broker.cluster {
        return cluster.coordinator().await;
    }
    broker.coordinator.clone()
}

pub async fn handle_connection<R>(
    reader: R,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    shutdown: watch::Receiver<bool>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
{
    handle_connection_with_options(reader, ingress_tx, limits, shutdown, None, None).await
}

pub async fn handle_connection_with_options<R>(
    mut reader: R,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    mut shutdown: watch::Receiver<bool>,
    idle_timeout: Option<Duration>,
    metrics: Option<Arc<Metrics>>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
{
    let mut forwarded: u64 = 0;
    loop {
        if *shutdown.borrow() {
            return Ok(forwarded);
        }
        let read = if let Some(timeout) = idle_timeout {
            tokio::select! {
                _ = shutdown.changed() => return Ok(forwarded),
                _ = tokio::time::sleep(timeout) => {
                    if let Some(metrics) = &metrics {
                        metrics.inc(&metrics.idle_timeouts);
                    }
                    tracing::debug!(forwarded, timeout_secs = timeout.as_secs(), "idle connection closed");
                    return Ok(forwarded);
                }
                result = read_frame(&mut reader, &limits) => result,
            }
        } else {
            tokio::select! {
                _ = shutdown.changed() => return Ok(forwarded),
                result = read_frame(&mut reader, &limits) => result,
            }
        };
        let message = match read {
            Ok(Some(message)) => message,
            Ok(None) => return Ok(forwarded),
            Err(e) => {
                if let Some(metrics) = &metrics {
                    metrics.inc(&metrics.frames_rejected);
                }
                tracing::warn!(error = %e, "frame rejected, closing connection");
                return Err(e);
            }
        };
        if let Some(metrics) = &metrics {
            metrics.inc(&metrics.frames_received);
        }
        tokio::select! {
            _ = shutdown.changed() => return Ok(forwarded),
            result = ingress_tx.send(message) => {
                if result.is_err() {
                    if let Some(metrics) = &metrics {
                        metrics.inc(&metrics.receiver_closed);
                    }
                    return Err(FrameError::ReceiverClosed);
                }
                forwarded += 1;
            }
        }
    }
}

async fn handle_tcp_connection(
    stream: TcpStream,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    if let Some(metrics) = &config.metrics {
        metrics.inc(&metrics.active_connections);
    }
    let _permit = permit;
    let metrics = config.metrics.clone();
    if config.v2.is_some() {
        let (read_half, write_half) = stream.into_split();
        let _ = handle_v2_connection(
            BufReader::new(read_half),
            write_half,
            ingress_tx,
            config.clone(),
            shutdown,
        )
        .await;
    } else {
        let _ = handle_connection_with_options(
            stream,
            ingress_tx,
            config.limits,
            shutdown,
            config.idle_timeout,
            metrics.clone(),
        )
        .await;
    }
    if let Some(metrics) = &metrics {
        metrics.dec(&metrics.active_connections);
    }
}

/// Protocol v2 connection: peeks the first byte of each frame to dispatch
/// between v1 bare frames (forwarded fire-and-forget to the legacy ingress)
/// and v2 opcode frames (produce-with-ack, fetch, commit-offset).
async fn handle_v2_connection<R, W>(
    reader: BufReader<R>,
    writer: W,
    legacy_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let cleanup_config = config.clone();
    let mut sessions: Vec<(GroupId, PartitionId, u64)> = Vec::new();
    let mut group_sessions: Vec<(GroupId, MemberId, u64)> = Vec::new();
    let result = handle_v2_connection_inner(
        reader,
        writer,
        legacy_tx,
        config,
        shutdown,
        &mut sessions,
        &mut group_sessions,
    )
    .await;
    let coordinator = match cleanup_config.v2.as_ref() {
        Some(broker) => broker_coordinator(broker).await,
        None => None,
    };
    if let Some(coordinator) = coordinator {
        for (group, member_id, epoch) in group_sessions {
            let _ = coordinator.leave_group(&group, &member_id, epoch).await;
        }
        for (group, partition, generation) in sessions {
            let _ = coordinator
                .release_session(&group, partition, generation)
                .await;
        }
    }
    result
}

async fn handle_v2_connection_inner<R, W>(
    mut reader: BufReader<R>,
    mut writer: W,
    legacy_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    mut shutdown: watch::Receiver<bool>,
    sessions: &mut Vec<(GroupId, PartitionId, u64)>,
    group_sessions: &mut Vec<(GroupId, MemberId, u64)>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let broker = config.v2.clone().expect("v2 enabled");
    let metrics = config.metrics.clone();
    let mut handled: u64 = 0;
    loop {
        if *shutdown.borrow() {
            return Ok(handled);
        }
        // Peek the first byte: v2 opcodes are >= 0x10, a v1 frame-length
        // prefix for any frame < 16 MiB starts with 0x00.
        let first = {
            let peek_read = async {
                match reader.fill_buf().await {
                    Ok([]) => PeekResult::Eof,
                    Ok(buf) => PeekResult::Byte(buf[0]),
                    Err(e) => PeekResult::Err(e),
                }
            };
            let peeked = if let Some(timeout) = config.idle_timeout {
                tokio::select! {
                    _ = shutdown.changed() => return Ok(handled),
                    _ = tokio::time::sleep(timeout) => {
                        if let Some(m) = &metrics { m.inc(&m.idle_timeouts); }
                        return Ok(handled);
                    }
                    result = peek_read => result,
                }
            } else {
                tokio::select! {
                    _ = shutdown.changed() => return Ok(handled),
                    result = peek_read => result,
                }
            };
            match peeked {
                PeekResult::Eof => return Ok(handled),
                PeekResult::Err(e) => return Err(FrameError::Io(e)),
                PeekResult::Byte(b) => b,
            }
        };
        if is_v2_opcode(first) {
            let frame_result = if let Some(timeout) = config.idle_timeout {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Ok(handled),
                    _ = tokio::time::sleep(timeout) => {
                        if let Some(m) = &metrics { m.inc(&m.idle_timeouts); }
                        return Ok(handled);
                    }
                    result = read_v2_frame(&mut reader) => result,
                }
            } else {
                tokio::select! {
                    _ = shutdown.changed() => return Ok(handled),
                    result = read_v2_frame(&mut reader) => result,
                }
            };
            let frame = match frame_result {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(handled),
                Err(e) => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(e);
                }
            };
            if let Some(m) = &metrics {
                m.inc(&m.frames_received);
            }
            match frame.opcode {
                OP_PRODUCE => {
                    handled += 1;
                    let ack = handle_v2_produce(&broker, &frame.body, &metrics, &mut shutdown)
                        .await
                        .unwrap_or(ProduceAck {
                            producer_id: 0,
                            producer_seq: 0,
                            global_sequence: u64::MAX,
                            status: ACK_ERROR,
                        });
                    let bytes = encode_produce_ack(&ack);
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_FETCH => {
                    handled += 1;
                    if let Some(m) = &metrics {
                        m.inc(&m.fetch_requests);
                    }
                    // Fetch is a pure read: race it against shutdown so a
                    // slow disk read cannot block termination; shutdown
                    // wins and the connection closes without a response.
                    let fetch_result = tokio::select! {
                        biased;
                        _ = shutdown.changed() => return Ok(handled),
                        result = handle_v2_fetch(&broker, &frame.body) => result,
                    };
                    match fetch_result {
                        Ok(bytes) => {
                            if let Some(m) = &metrics {
                                let served = u32::from_be_bytes(
                                    bytes
                                        .get(17..21)
                                        .and_then(|b| b.try_into().ok())
                                        .unwrap_or_default(),
                                );
                                m.inc_n(&m.fetch_records_served, served as u64);
                            }
                            if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                                return Ok(handled);
                            }
                        }
                        Err(e) => {
                            if let Some(m) = &metrics {
                                m.inc(&m.frames_rejected);
                            }
                            tracing::warn!(error = %e, "fetch failed, closing connection");
                            return Err(FrameError::Io(io::Error::other(e.to_string())));
                        }
                    }
                }
                OP_COMMIT_OFFSET => {
                    handled += 1;
                    // Commit-offset persists the offset: like produce, it
                    // must drain to its durable result rather than being
                    // abandoned mid-write by a shutdown race.
                    match handle_v2_commit(&broker, &frame.body).await {
                        Ok(bytes) => {
                            if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                                return Ok(handled);
                            }
                        }
                        Err(e) => {
                            if let Some(m) = &metrics {
                                m.inc(&m.frames_rejected);
                            }
                            tracing::warn!(error = %e, "commit failed, closing connection");
                            return Err(FrameError::Io(io::Error::other(e.to_string())));
                        }
                    }
                }
                OP_JOIN_GROUP => {
                    handled += 1;
                    let bytes = handle_join_group(&broker, &metrics, &frame.body, sessions).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_RELIABLE_FETCH => {
                    handled += 1;
                    let bytes = handle_reliable_fetch(&broker, &metrics, &frame.body).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_DELIVERY_ACK => {
                    handled += 1;
                    let bytes = handle_delivery_ack(&broker, &metrics, &frame.body, false).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_DELIVERY_NACK => {
                    handled += 1;
                    let bytes = handle_delivery_ack(&broker, &metrics, &frame.body, true).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_JOIN_GROUP_V2 => {
                    handled += 1;
                    let bytes = handle_join_group_v2(
                        &broker,
                        &metrics,
                        &frame.body,
                        sessions,
                        group_sessions,
                    )
                    .await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_HEARTBEAT => {
                    handled += 1;
                    let bytes = handle_heartbeat(&broker, &metrics, &frame.body, sessions).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                OP_LEAVE_GROUP => {
                    handled += 1;
                    let bytes = handle_leave_group(&broker, &metrics, &frame.body).await;
                    if !write_bounded(&mut writer, &bytes, config.write_timeout).await {
                        return Ok(handled);
                    }
                }
                _ => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(FrameError::Io(io::Error::other("unknown v2 opcode")));
                }
            }
        } else {
            // Legacy v1 frame on a v2 connection: forward fire-and-forget.
            let message = match read_frame(&mut reader, &config.limits).await {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(handled),
                Err(e) => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(e);
                }
            };
            if let Some(m) = &metrics {
                m.inc(&m.frames_received);
            }
            let sent = tokio::select! {
                _ = shutdown.changed() => return Ok(handled),
                result = legacy_tx.send(message) => result,
            };
            if sent.is_err() {
                if let Some(m) = &metrics {
                    m.inc(&m.receiver_closed);
                }
                return Err(FrameError::ReceiverClosed);
            }
            handled += 1;
        }
    }
}

enum PeekResult {
    Eof,
    Byte(u8),
    Err(io::Error),
}

fn is_v2_opcode(byte: u8) -> bool {
    matches!(
        byte,
        OP_PRODUCE
            | OP_FETCH
            | OP_COMMIT_OFFSET
            | OP_JOIN_GROUP
            | OP_RELIABLE_FETCH
            | OP_DELIVERY_ACK
            | OP_DELIVERY_NACK
            | OP_JOIN_GROUP_V2
            | OP_HEARTBEAT
            | OP_LEAVE_GROUP
    )
}

fn delivery_status(error: &CoordinatorError) -> u8 {
    match error {
        CoordinatorError::StaleSession => DELIVERY_STALE_SESSION,
        CoordinatorError::InvalidDelivery => DELIVERY_INVALID,
        CoordinatorError::DuplicateDelivery => DELIVERY_DUPLICATE,
        CoordinatorError::OffsetExpired { .. } => DELIVERY_OFFSET_EXPIRED,
        _ => DELIVERY_ERROR,
    }
}

async fn handle_join_group(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
    sessions: &mut Vec<(GroupId, PartitionId, u64)>,
) -> Vec<u8> {
    let (partition_id, group_name) = match parse_join_group(body) {
        Ok(parsed) => parsed,
        Err(error) => {
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            tracing::warn!(error = %error, "invalid join-group frame");
            return encode_join_ack(0, 0, 0, DELIVERY_ERROR);
        }
    };
    if partition_id as usize >= broker.lane_count {
        return encode_join_ack(partition_id, 0, 0, DELIVERY_ERROR);
    }
    let partition = PartitionId(partition_id);
    let group = match GroupId::new(&group_name) {
        Ok(group) => group,
        Err(_) => return encode_join_ack(partition_id, 0, 0, DELIVERY_ERROR),
    };
    let Some(coordinator) = &broker_coordinator(broker).await else {
        return encode_join_ack(partition_id, 0, 0, no_coordinator_status(broker));
    };
    match coordinator.join(&group, partition).await {
        Ok(outcome) => {
            sessions.push((group, partition, outcome.generation));
            encode_join_ack(
                partition_id,
                outcome.generation,
                outcome.committed.0,
                DELIVERY_OK,
            )
        }
        Err(error) => {
            tracing::warn!(error = %error, "join-group failed");
            encode_join_ack(partition_id, 0, 0, DELIVERY_ERROR)
        }
    }
}

async fn handle_join_group_v2(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
    sessions: &mut Vec<(GroupId, PartitionId, u64)>,
    group_sessions: &mut Vec<(GroupId, MemberId, u64)>,
) -> Vec<u8> {
    let parsed = match parse_join_group_v2(body) {
        Ok(parsed) => parsed,
        Err(error) => {
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            tracing::warn!(error = %error, "invalid join-group-v2 frame");
            return encode_group_response(OP_JOIN_GROUP_V2_RESPONSE, 0, &[], DELIVERY_ERROR);
        }
    };
    let (partition_count, member_name, group_name) = parsed;
    let (Ok(group), Ok(member_id)) = (GroupId::new(&group_name), MemberId::new(&member_name))
    else {
        return encode_group_response(OP_JOIN_GROUP_V2_RESPONSE, 0, &[], DELIVERY_ERROR);
    };
    if partition_count as usize != broker.lane_count {
        return encode_group_response(OP_JOIN_GROUP_V2_RESPONSE, 0, &[], DELIVERY_ERROR);
    }
    let coordinator_owned = broker_coordinator(broker).await;
    let Some(coordinator) = &coordinator_owned else {
        return encode_group_response(
            OP_JOIN_GROUP_V2_RESPONSE,
            0,
            &[],
            no_coordinator_status(broker),
        );
    };
    let partitions: Vec<PartitionId> = (0..partition_count).map(PartitionId).collect();
    match coordinator
        .join_group(&group, &member_id, &partitions)
        .await
    {
        Ok(outcome) => {
            let owned: Vec<(u32, u64)> = outcome.owned.iter().map(|(p, g)| (p.0, *g)).collect();
            for (partition, generation) in &outcome.owned {
                sessions.push((group.clone(), *partition, *generation));
            }
            group_sessions.push((group, member_id, outcome.epoch));
            encode_group_response_v2(
                OP_JOIN_GROUP_V2_RESPONSE,
                outcome.epoch,
                &owned,
                DELIVERY_OK,
            )
        }
        Err(error) => {
            let status = delivery_status(&error);
            encode_group_response(OP_JOIN_GROUP_V2_RESPONSE, 0, &[], status)
        }
    }
}

async fn handle_heartbeat(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
    sessions: &mut Vec<(GroupId, PartitionId, u64)>,
) -> Vec<u8> {
    let parsed = match parse_heartbeat(body) {
        Ok(parsed) => parsed,
        Err(error) => {
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            tracing::warn!(error = %error, "invalid heartbeat frame");
            return encode_group_response(OP_HEARTBEAT_RESPONSE, 0, &[], DELIVERY_ERROR);
        }
    };
    let (epoch, member_name, group_name) = parsed;
    let (Ok(group), Ok(member_id)) = (GroupId::new(&group_name), MemberId::new(&member_name))
    else {
        return encode_group_response(OP_HEARTBEAT_RESPONSE, 0, &[], DELIVERY_ERROR);
    };
    let coordinator_owned = broker_coordinator(broker).await;
    let Some(coordinator) = &coordinator_owned else {
        return encode_group_response(OP_HEARTBEAT_RESPONSE, 0, &[], no_coordinator_status(broker));
    };
    match coordinator.heartbeat(&group, &member_id, epoch).await {
        Ok(outcome) => {
            let owned: Vec<(u32, u64)> = outcome.owned.iter().map(|(p, g)| (p.0, *g)).collect();
            for (partition, generation) in &outcome.owned {
                sessions.push((group.clone(), *partition, *generation));
            }
            encode_group_response_v2(OP_HEARTBEAT_RESPONSE, outcome.epoch, &owned, DELIVERY_OK)
        }
        Err(error) => {
            let status = delivery_status(&error);
            encode_group_response(OP_HEARTBEAT_RESPONSE, 0, &[], status)
        }
    }
}

async fn handle_leave_group(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
) -> Vec<u8> {
    let parsed = match parse_heartbeat(body) {
        Ok(parsed) => parsed,
        Err(error) => {
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            tracing::warn!(error = %error, "invalid leave-group frame");
            return encode_group_response(OP_LEAVE_GROUP_RESPONSE, 0, &[], DELIVERY_ERROR);
        }
    };
    let (epoch, member_name, group_name) = parsed;
    let (Ok(group), Ok(member_id)) = (GroupId::new(&group_name), MemberId::new(&member_name))
    else {
        return encode_group_response(OP_LEAVE_GROUP_RESPONSE, 0, &[], DELIVERY_ERROR);
    };
    let coordinator_owned = broker_coordinator(broker).await;
    let Some(coordinator) = &coordinator_owned else {
        return encode_group_response(
            OP_LEAVE_GROUP_RESPONSE,
            0,
            &[],
            no_coordinator_status(broker),
        );
    };
    match coordinator.leave_group(&group, &member_id, epoch).await {
        Ok(()) => encode_group_response(OP_LEAVE_GROUP_RESPONSE, epoch, &[], DELIVERY_OK),
        Err(error) => {
            let status = delivery_status(&error);
            encode_group_response(OP_LEAVE_GROUP_RESPONSE, 0, &[], status)
        }
    }
}

async fn handle_reliable_fetch(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
) -> Vec<u8> {
    let encode_response = |partition_id: u32,
                           generation: u64,
                           status: u8,
                           records: &[crate::consumer_coordinator::DeliveredRecord]|
     -> Vec<u8> {
        let mut out = Vec::new();
        out.push(OP_RELIABLE_FETCH_RESPONSE);
        out.extend_from_slice(&[0u8; 4]);
        out.extend_from_slice(&partition_id.to_be_bytes());
        out.extend_from_slice(&generation.to_be_bytes());
        out.push(status);
        out.extend_from_slice(&(records.len() as u32).to_be_bytes());
        for record in records {
            out.extend_from_slice(&record.delivery_id.to_be_bytes());
            out.extend_from_slice(&record.offset.0.to_be_bytes());
            out.extend_from_slice(&record.producer_sequence.to_be_bytes());
            out.extend_from_slice(&record.attempt.to_be_bytes());
            out.extend_from_slice(&(record.key.len() as u16).to_be_bytes());
            out.extend_from_slice(&(record.value.len() as u32).to_be_bytes());
            out.extend_from_slice(&record.key);
            out.extend_from_slice(&record.value);
        }
        let body_len = (out.len() - 5) as u32;
        out[1..5].copy_from_slice(&body_len.to_be_bytes());
        out
    };
    let (partition_id, generation, max_records, group_name) = match parse_reliable_fetch(body) {
        Ok(parsed) => parsed,
        Err(error) => {
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            tracing::warn!(error = %error, "invalid reliable-fetch frame");
            let partition_id = if body.len() >= 4 {
                u32::from_be_bytes(body[0..4].try_into().unwrap())
            } else {
                0
            };
            return encode_response(partition_id, 0, DELIVERY_ERROR, &[]);
        }
    };
    let partition = PartitionId(partition_id);
    let group = match GroupId::new(&group_name) {
        Ok(group) => group,
        Err(_) => return encode_response(partition_id, generation, DELIVERY_ERROR, &[]),
    };
    let coordinator_owned = broker_coordinator(broker).await;
    let Some(coordinator) = &coordinator_owned else {
        return encode_response(partition_id, generation, no_coordinator_status(broker), &[]);
    };
    match coordinator
        .fetch_bounded(
            &group,
            partition,
            generation,
            max_records,
            MAX_V2_BODY.saturating_sub(64),
        )
        .await
    {
        Ok(records) => encode_response(partition_id, generation, DELIVERY_OK, &records),
        Err(error) => {
            let status = delivery_status(&error);
            tracing::warn!(error = %error, "reliable fetch failed");
            encode_response(partition_id, generation, status, &[])
        }
    }
}

async fn handle_delivery_ack(
    broker: &V2Broker,
    metrics: &Option<Arc<Metrics>>,
    body: &[u8],
    nack: bool,
) -> Vec<u8> {
    let opcode = if nack {
        OP_DELIVERY_NACK_RESPONSE
    } else {
        OP_DELIVERY_ACK_RESPONSE
    };
    let parsed = if nack {
        match parse_delivery_nack(body) {
            Ok((partition_id, generation, delivery_id, offset, group_name, reason)) => Some((
                partition_id,
                generation,
                delivery_id,
                offset,
                group_name,
                reason,
            )),
            Err(error) => {
                if let Some(m) = metrics {
                    m.inc(&m.frames_rejected);
                }
                tracing::warn!(error = %error, "invalid delivery-nack frame");
                None
            }
        }
    } else {
        match parse_delivery_ack(body) {
            Ok((partition_id, generation, delivery_id, offset, group_name)) => Some((
                partition_id,
                generation,
                delivery_id,
                offset,
                group_name,
                String::new(),
            )),
            Err(error) => {
                if let Some(m) = metrics {
                    m.inc(&m.frames_rejected);
                }
                tracing::warn!(error = %error, "invalid delivery-ack frame");
                None
            }
        }
    };
    let Some((partition_id, generation, delivery_id, offset, group_name, reason)) = parsed else {
        let partition_id = if body.len() >= 4 {
            u32::from_be_bytes(body[0..4].try_into().unwrap())
        } else {
            0
        };
        return encode_delivery_response(opcode, partition_id, 0, DELIVERY_ERROR);
    };
    let partition = PartitionId(partition_id);
    let group = match GroupId::new(&group_name) {
        Ok(group) => group,
        Err(_) => return encode_delivery_response(opcode, partition_id, 0, DELIVERY_ERROR),
    };
    let coordinator_owned = broker_coordinator(broker).await;
    let Some(coordinator) = &coordinator_owned else {
        return encode_delivery_response(opcode, partition_id, 0, no_coordinator_status(broker));
    };
    let result = if nack {
        coordinator
            .nack(
                &group,
                partition,
                generation,
                delivery_id,
                LogOffset(offset),
                &reason,
            )
            .await
            .map(|outcome| (outcome.committed, outcome.dead_lettered))
    } else {
        coordinator
            .ack(
                &group,
                partition,
                generation,
                delivery_id,
                LogOffset(offset),
            )
            .await
            .map(|outcome| (outcome.committed, outcome.dead_lettered))
    };
    match result {
        Ok((committed, dead_lettered)) => {
            let status = if dead_lettered {
                DELIVERY_DEAD_LETTERED
            } else {
                DELIVERY_OK
            };
            encode_delivery_response(opcode, partition_id, committed.0, status)
        }
        Err(error) => {
            let status = delivery_status(&error);
            let committed = coordinator
                .committed_offset(&group, partition)
                .await
                .unwrap_or(LogOffset::ZERO);
            encode_delivery_response(opcode, partition_id, committed.0, status)
        }
    }
}

/// One produce already admitted to the ingress channel. Resolved by the
/// coordinator only after durable commit + dedup persistence; if the
/// reply channel drops (pipeline died) it resolves as an error ack —
/// never a fabricated success.
async fn await_produce_reply(
    broker: &V2Broker,
    resp_rx: tokio::sync::oneshot::Receiver<crate::commit::IngressAck>,
) -> Option<crate::commit::IngressAck> {
    let mut resp_rx = resp_rx;
    match &broker.health {
        Some(health) => {
            tokio::select! {
                biased;
                result = &mut resp_rx => result.ok(),
                _ = health.failed() => resp_rx.try_recv().ok()
            }
        }
        None => (&mut resp_rx).await.ok(),
    }
}

async fn handle_v2_produce(
    broker: &V2Broker,
    body: &[u8],
    metrics: &Option<Arc<Metrics>>,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<ProduceAck> {
    let (producer_id, producer_seq, key, value) = match parse_produce(body) {
        Ok(parsed) => parsed,
        Err(e) => {
            tracing::warn!(error = %e, "invalid v2 produce frame");
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            return Some(ProduceAck {
                producer_id: 0,
                producer_seq: 0,
                global_sequence: u64::MAX,
                status: ACK_ERROR,
            });
        }
    };
    // Admission gate (Issue #12): a failed pipeline must not accept new
    // work — its durability is uncertain. Refuse with an error ack rather
    // than queueing into a dead pipeline or (worse) acking success.
    if let Some(health) = &broker.health {
        if health.is_failed() || (health.has_health_gate() && !health.is_ready()) {
            tracing::warn!("produce refused: pipeline unhealthy");
            return Some(ProduceAck {
                producer_id,
                producer_seq,
                global_sequence: u64::MAX,
                status: ACK_ERROR,
            });
        }
    }
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel::<IngressAck>();
    let message = IngressMessage {
        key,
        value,
        producer: Some((producer_id, producer_seq)),
        resp: Some(resp_tx),
    };
    let sent = tokio::select! {
        _ = shutdown.changed() => return None,
        result = broker.ingress_tx.send(message) => result,
    };
    if sent.is_err() {
        if let Some(m) = metrics {
            m.inc(&m.receiver_closed);
        }
        return Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: u64::MAX,
            status: ACK_ERROR,
        });
    }
    // Already admitted: DRAIN, do not race shutdown against the reply.
    // A graceful shutdown mid-produce must still resolve from the durable
    // ack; if the pipeline dies instead, `await_produce_reply` races the
    // health flag and resolves error (never a fabricated success).
    let ack_result: Option<IngressAck> = await_produce_reply(broker, resp_rx).await;
    match ack_result {
        Some(ack) => Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: ack.global_sequence,
            status: ack.status,
        }),
        None => Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: u64::MAX,
            status: ACK_ERROR,
        }),
    }
}

async fn handle_v2_fetch(broker: &V2Broker, body: &[u8]) -> Result<Vec<u8>, String> {
    let (partition_id, from, group, max_records) = parse_fetch(body).map_err(|e| e.to_string())?;
    let partition = PartitionId(partition_id);
    let start = match from {
        u64::MAX => {
            let group_name = group
                .as_deref()
                .ok_or("group required for committed fetch")?;
            let group_id = GroupId::new(group_name).map_err(|e| e.to_string())?;
            match &broker_coordinator(broker).await {
                Some(coordinator) => coordinator
                    .committed_offset(&group_id, partition)
                    .await
                    .map_err(|e| e.to_string())?,
                None if broker.cluster.is_some() => {
                    return Err(
                        "not leader: committed fetch requires the cluster leader".to_string()
                    )
                }
                None => load_committed(&broker.storage_root, &group_id, partition)
                    .await
                    .map_err(|e| e.to_string())?,
            }
        }
        offset => LogOffset(offset),
    };
    let visible_end = broker.visibility.visible_end(partition);
    let retained = crate::storage::retained_start(&broker.storage_root, partition)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(5 + 4 + 8 + 4);
    out.push(crate::netproto::OP_FETCH_RESPONSE);
    // Placeholder for length; patched after records are encoded.
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&partition_id.to_be_bytes());
    let header_end = out.len() + 8 + 4;
    out.extend_from_slice(&[0u8; 8]); // next_offset placeholder
    out.extend_from_slice(&[0u8; 4]); // record_count placeholder
    let mut next_offset = start;
    let mut count: u32 = 0;
    if start < retained {
        tracing::warn!(
            partition = partition_id,
            requested = start.0,
            retained_start = retained.0,
            visible_end = visible_end.0,
            "fetch offset expired by retention"
        );
        next_offset = retained;
    } else if start < visible_end {
        let mut reader = LogReader::open(
            &broker.storage_root,
            partition,
            broker.segment_config,
            start,
        )
        .await
        .map_err(|e| e.to_string())?;
        while count < max_records {
            if reader.next_offset() >= visible_end {
                break;
            }
            match reader.next_record().await {
                Ok(Some(record)) => {
                    out.extend_from_slice(&record.producer_sequence.to_be_bytes());
                    out.extend_from_slice(&record.offset.0.to_be_bytes());
                    out.extend_from_slice(&(record.key.len() as u16).to_be_bytes());
                    out.extend_from_slice(&(record.value.len() as u32).to_be_bytes());
                    out.extend_from_slice(&record.key);
                    out.extend_from_slice(&record.value);
                    next_offset = record.offset.inc();
                    count += 1;
                }
                Ok(None) => break,
                Err(e) => return Err(e.to_string()),
            }
        }
    }
    let body_len = (out.len() - 5) as u32;
    out[1..5].copy_from_slice(&body_len.to_be_bytes());
    out[9..17].copy_from_slice(&next_offset.0.to_be_bytes());
    out[17..21].copy_from_slice(&count.to_be_bytes());
    let _ = header_end;
    Ok(out)
}

async fn handle_v2_commit(broker: &V2Broker, body: &[u8]) -> Result<Vec<u8>, String> {
    let (partition_id, offset, group_name) = parse_commit(body).map_err(|e| e.to_string())?;
    let partition = PartitionId(partition_id);
    let group_id = GroupId::new(&group_name).map_err(|e| e.to_string())?;
    let committed = LogOffset(offset);
    let visible_end = broker.visibility.visible_end(partition);
    let encode_ack = |status: u8, off: LogOffset| -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + 4 + 8 + 1);
        out.push(crate::netproto::OP_COMMIT_ACK);
        out.extend_from_slice(&((4 + 8 + 1) as u32).to_be_bytes());
        out.extend_from_slice(&partition_id.to_be_bytes());
        out.extend_from_slice(&off.0.to_be_bytes());
        out.push(status);
        out
    };
    if let Some(coordinator) = &broker_coordinator(broker).await {
        return match coordinator
            .commit_through(&group_id, partition, committed, visible_end)
            .await
        {
            Ok(off) => Ok(encode_ack(0, off)),
            Err(
                error @ (CoordinatorError::OffsetRegression { .. }
                | CoordinatorError::BeyondVisible { .. }
                | CoordinatorError::ReliableManagedGroup),
            ) => {
                let _ = error;
                let current = coordinator
                    .committed_offset(&group_id, partition)
                    .await
                    .unwrap_or(LogOffset::ZERO);
                Ok(encode_ack(1, current))
            }
            Err(error) => Err(error.to_string()),
        };
    }
    let current = load_committed(&broker.storage_root, &group_id, partition)
        .await
        .map_err(|e| e.to_string())?;
    if broker.cluster.is_some() {
        return Ok(encode_ack(1, current));
    }
    if committed < current || committed > visible_end {
        return Ok(encode_ack(1, current));
    }
    persist_committed(&broker.storage_root, &group_id, partition, committed)
        .await
        .map_err(|e| e.to_string())?;
    Ok(encode_ack(0, committed))
}

pub async fn run_server(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    run_server_with_config(
        listener,
        ingress_tx,
        ServerConfig {
            limits,
            ..ServerConfig::default()
        },
        shutdown,
    )
    .await
}

/// How long [`run_server_with_config`] waits for connection handlers to
/// finish after shutdown is signalled before aborting them. Handlers that
/// cannot finish within the bound are aborted and reported — shutdown
/// never hangs indefinitely, and the timeout is explicit, not silent.
pub const HANDLER_JOIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Why the accept loop ended; kept distinct so graceful shutdown (`Ok`)
/// is never conflated with a fatal listener failure (`Err`).
enum AcceptOutcome {
    Shutdown,
    Fatal(io::Error),
}

/// Runs the TCP server with an explicit, cancellation-safe lifecycle
/// (Issue #12 follow-up):
///
/// 1. The accept loop only ever exits by *stopping accepting first* —
///    either because the caller's `shutdown` watch fired (graceful) or
///    because `listener.accept()` failed fatally.
/// 2. On **either** exit it signals the internal shutdown watch handed to
///    every connection handler, so idle/blocked handlers unblock instead
///    of being joined while still waiting for client activity (the old
///    fatal-path deadlock).
/// 3. It then joins every handler — panics are surfaced as errors, never
///    silently dropped — with a [`HANDLER_JOIN_TIMEOUT`] bound; handlers
///    that outlive the bound are aborted and the timeout reported.
///
/// Graceful shutdown returns `Ok(())`; a fatal accept error returns
/// `Err` **after** handlers have been signalled and joined.
pub async fn run_server_with_config(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    run_server_with_listener(
        Arc::new(listener),
        ingress_tx,
        config,
        shutdown,
        |l| async move { l.accept().await },
    )
    .await
}

/// Internal accept-loop driver. `accept_once` is the injection point tests
/// use to simulate a fatal listener failure while a client is connected
/// and idle; production passes the real `TcpListener::accept`.
/// Test/supervision hook: same lifecycle as [`run_server_with_config`]
/// but the accept operation is supplied by the caller, letting tests
/// inject a fatal accept failure while an idle client is connected.
pub async fn run_server_with_config_and_accept<F, Fut>(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
    accept_once: F,
) -> io::Result<()>
where
    F: FnMut(Arc<TcpListener>) -> Fut,
    Fut: std::future::Future<Output = io::Result<(TcpStream, std::net::SocketAddr)>>,
{
    run_server_with_listener(
        Arc::new(listener),
        ingress_tx,
        config,
        shutdown,
        accept_once,
    )
    .await
}

async fn run_server_with_listener<F, Fut>(
    listener: Arc<TcpListener>,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    mut shutdown: watch::Receiver<bool>,
    mut accept_once: F,
) -> io::Result<()>
where
    F: FnMut(Arc<TcpListener>) -> Fut,
    Fut: std::future::Future<Output = io::Result<(TcpStream, std::net::SocketAddr)>>,
{
    let semaphore = Arc::new(Semaphore::new(config.max_connections.max(1)));
    // Internal watch: the accept loop flips this on BOTH exit paths, so
    // handlers always observe shutdown before being joined.
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut handlers: Vec<JoinHandle<()>> = Vec::new();
    let outcome = loop {
        handlers.retain(|h| !h.is_finished());
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break AcceptOutcome::Shutdown;
                }
            }
            accepted = accept_once(listener.clone()) => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => break AcceptOutcome::Fatal(e),
                };
                if let Some(metrics) = &config.metrics {
                    metrics.inc(&metrics.connections_accepted);
                }
                match semaphore.clone().try_acquire_owned() {
                    Ok(permit) => {
                        tracing::debug!(peer = %stream.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "?".to_string()), "connection accepted");
                        handlers.push(tokio::spawn(handle_tcp_connection(stream, ingress_tx.clone(), config.clone(), stop_rx.clone(), permit)));
                    }
                    Err(_) => {
                        if let Some(metrics) = &config.metrics {
                            metrics.inc(&metrics.connections_rejected);
                        }
                        tracing::warn!(limit = config.max_connections, "connection rejected at limit");
                        drop(stream);
                    }
                }
            }
        }
    };
    // Stop accepting first (we have left the loop), then signal every
    // handler, then join them all — on the graceful AND fatal paths.
    let _ = stop_tx.send(true);
    let mut handler_error: Option<String> = None;
    for handler in handlers {
        let abort_handle = handler.abort_handle();
        match tokio::time::timeout(HANDLER_JOIN_TIMEOUT, handler).await {
            Ok(Ok(())) => {}
            Ok(Err(join_err)) => {
                tracing::error!(error = %join_err, "connection handler panicked during shutdown");
                handler_error
                    .get_or_insert_with(|| format!("connection handler panicked: {join_err}"));
            }
            Err(_) => {
                abort_handle.abort();
                tracing::error!(
                    timeout_secs = HANDLER_JOIN_TIMEOUT.as_secs(),
                    "connection handler did not finish within join timeout; aborting"
                );
                handler_error.get_or_insert_with(|| {
                    format!(
                        "connection handler exceeded {:?} shutdown join timeout and was aborted",
                        HANDLER_JOIN_TIMEOUT
                    )
                });
            }
        }
    }
    match outcome {
        AcceptOutcome::Shutdown => match handler_error {
            Some(msg) => Err(io::Error::other(msg)),
            None => Ok(()),
        },
        AcceptOutcome::Fatal(e) => Err(e),
    }
}
