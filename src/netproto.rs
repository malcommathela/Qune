//! TCP protocol v2: producer acks with identity/dedup + consumer fetch.
//!
//! Wire format (all integers big-endian). Every frame starts with a 1-byte
//! opcode followed by a 4-byte length of the rest, then the body:
//!
//! Produce (client -> broker), opcode 0x10:
//!   producer_id: u16 | producer_seq: u64 | key_len: u16 | value_len: u32
//!   key bytes | value bytes
//!
//! ProduceAck (broker -> client), opcode 0x11:
//!   producer_id: u16 | producer_seq: u64 | global_sequence: u64 | status: u8
//!   status: 0 = committed (durable), 1 = duplicate (already committed,
//!   global_sequence is the original), 2 = out-of-order (producer_seq is
//!   ahead of the next expected; nothing was stored), 3 = error
//!
//! Fetch (client -> broker), opcode 0x20:
//!   partition: u32 | from_offset: u64 (u64::MAX = committed group offset)
//!   group_len: u16 | max_records: u32 | group bytes (may be empty when
//!   from_offset is explicit)
//!
//! FetchResponse (broker -> client), opcode 0x21:
//!   partition: u32 | next_offset: u64 | record_count: u32
//!   records... each: sequence: u64 | offset: u64 | key_len: u16 |
//!   value_len: u32 | key | value
//!
//! CommitOffset (client -> broker), opcode 0x30:
//!   partition: u32 | offset: u64 | group_len: u16 | group bytes
//!
//! CommitAck (broker -> client), opcode 0x31:
//!   partition: u32 | committed: u64 | status: u8 (0 ok, 1 error)
//!
//! Protocol v1 (bare produce frames, see frame.rs) remains accepted on the
//! same listener for backwards compatibility; v1 frames are distinguished
//! by their first byte: v2 opcodes are all >= 0x10 while a v1 frame length
//! prefix's first byte is 0x00 for any frame < 16 MiB (max frame is 1 MiB),
//! so the two never collide after buffering the first 5 bytes... in
//! practice the server peeks the first byte via a buffered reader.

use crate::frame::FrameError;
use crate::storage::crc32;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const OP_PRODUCE: u8 = 0x10;
pub const OP_PRODUCE_ACK: u8 = 0x11;
pub const OP_FETCH: u8 = 0x20;
pub const OP_FETCH_RESPONSE: u8 = 0x21;
pub const OP_COMMIT_OFFSET: u8 = 0x30;
pub const OP_COMMIT_ACK: u8 = 0x31;
pub const OP_JOIN_GROUP: u8 = 0x40;
pub const OP_JOIN_ACK: u8 = 0x41;
pub const OP_RELIABLE_FETCH: u8 = 0x42;
pub const OP_RELIABLE_FETCH_RESPONSE: u8 = 0x43;
pub const OP_DELIVERY_ACK: u8 = 0x44;
pub const OP_DELIVERY_ACK_RESPONSE: u8 = 0x45;
pub const OP_DELIVERY_NACK: u8 = 0x46;
pub const OP_DELIVERY_NACK_RESPONSE: u8 = 0x47;
pub const OP_JOIN_GROUP_V2: u8 = 0x48;
pub const OP_JOIN_GROUP_V2_RESPONSE: u8 = 0x49;
pub const OP_HEARTBEAT: u8 = 0x4a;
pub const OP_HEARTBEAT_RESPONSE: u8 = 0x4b;
pub const OP_LEAVE_GROUP: u8 = 0x4c;
pub const OP_LEAVE_GROUP_RESPONSE: u8 = 0x4d;
pub const MAX_PARTITIONS: u32 = 1024;

pub const MAX_V2_BODY: usize = 1 << 20;
pub const MAX_GROUP_LEN: usize = 64;
pub const MAX_FETCH_RECORDS: u32 = 1024;

pub const ACK_COMMITTED: u8 = 0;
pub const ACK_DUPLICATE: u8 = 1;
pub const ACK_OUT_OF_ORDER: u8 = 2;
pub const ACK_ERROR: u8 = 3;

pub const DELIVERY_OK: u8 = 0;
pub const DELIVERY_ERROR: u8 = 1;
pub const DELIVERY_STALE_SESSION: u8 = 2;
pub const DELIVERY_INVALID: u8 = 3;
pub const DELIVERY_DUPLICATE: u8 = 4;
pub const DELIVERY_DEAD_LETTERED: u8 = 5;
pub const DELIVERY_OFFSET_EXPIRED: u8 = 6;
pub const DELIVERY_NOT_LEADER: u8 = 7;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProduceRequest {
    pub producer_id: u16,
    pub producer_seq: u64,
    pub key_len: usize,
}

#[derive(Clone, Debug)]
pub struct ProduceAck {
    pub producer_id: u16,
    pub producer_seq: u64,
    pub global_sequence: u64,
    pub status: u8,
}

pub fn encode_produce(producer_id: u16, producer_seq: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
    let body_len = 2 + 8 + 2 + 4 + key.len() + value.len();
    let mut out = Vec::with_capacity(1 + 4 + body_len);
    out.push(OP_PRODUCE);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.extend_from_slice(&producer_id.to_be_bytes());
    out.extend_from_slice(&producer_seq.to_be_bytes());
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    out
}

pub fn encode_fetch(
    partition: u32,
    from_offset: u64,
    group: Option<&str>,
    max_records: u32,
) -> Vec<u8> {
    let group_bytes = group.map(|g| g.as_bytes()).unwrap_or(&[]);
    let body_len = 4 + 8 + 2 + 4 + group_bytes.len();
    let mut out = Vec::with_capacity(1 + 4 + body_len);
    out.push(OP_FETCH);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.extend_from_slice(&partition.to_be_bytes());
    out.extend_from_slice(&from_offset.to_be_bytes());
    out.extend_from_slice(&(group_bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(&max_records.to_be_bytes());
    out.extend_from_slice(group_bytes);
    out
}

pub fn encode_commit_offset(partition: u32, offset: u64, group: &str) -> Vec<u8> {
    let body_len = 4 + 8 + 2 + group.len();
    let mut out = Vec::with_capacity(1 + 4 + body_len);
    out.push(OP_COMMIT_OFFSET);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.extend_from_slice(&partition.to_be_bytes());
    out.extend_from_slice(&offset.to_be_bytes());
    out.extend_from_slice(&(group.len() as u16).to_be_bytes());
    out.extend_from_slice(group.as_bytes());
    out
}

pub fn encode_produce_ack(ack: &ProduceAck) -> Vec<u8> {
    let body_len = 2 + 8 + 8 + 1;
    let mut out = Vec::with_capacity(1 + 4 + body_len);
    out.push(OP_PRODUCE_ACK);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.extend_from_slice(&ack.producer_id.to_be_bytes());
    out.extend_from_slice(&ack.producer_seq.to_be_bytes());
    out.extend_from_slice(&ack.global_sequence.to_be_bytes());
    out.push(ack.status);
    out
}

fn be_u16(b: &[u8]) -> u16 {
    u16::from_be_bytes(b[..2].try_into().unwrap())
}
fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes(b[..4].try_into().unwrap())
}
fn be_u64(b: &[u8]) -> u64 {
    u64::from_be_bytes(b[..8].try_into().unwrap())
}

pub struct V2Frame {
    pub opcode: u8,
    pub body: Vec<u8>,
}

/// Reads one v2 frame. Returns Ok(None) on clean EOF at a frame boundary.
pub async fn read_v2_frame<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<V2Frame>, FrameError> {
    let mut op = [0u8; 1];
    let n = fill(reader, &mut op).await?;
    if n == 0 {
        return Ok(None);
    }
    let mut len = [0u8; 4];
    if fill(reader, &mut len).await? < 4 {
        return Err(FrameError::TruncatedHeader);
    }
    let body_len = be_u32(&len) as usize;
    if body_len > MAX_V2_BODY {
        return Err(FrameError::FrameTooLarge {
            frame_len: body_len,
            max: MAX_V2_BODY,
        });
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 && fill(reader, &mut body).await? < body_len {
        return Err(FrameError::TruncatedBody);
    }
    Ok(Some(V2Frame {
        opcode: op[0],
        body,
    }))
}

async fn fill<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> Result<usize, FrameError> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(FrameError::Io(e)),
        }
    }
    Ok(filled)
}

pub fn parse_produce(body: &[u8]) -> Result<(u16, u64, Vec<u8>, Vec<u8>), FrameError> {
    if body.len() < 16 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let producer_id = be_u16(&body[0..2]);
    let producer_seq = be_u64(&body[2..10]);
    let key_len = be_u16(&body[10..12]) as usize;
    let value_len = be_u32(&body[12..16]) as usize;
    if key_len == 0 {
        return Err(FrameError::EmptyKey);
    }
    if 16usize
        .checked_add(key_len)
        .and_then(|n| n.checked_add(value_len))
        != Some(body.len())
    {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len,
            value_len,
        });
    }
    let key = body[16..16 + key_len].to_vec();
    let value = body[16 + key_len..].to_vec();
    Ok((producer_id, producer_seq, key, value))
}

pub fn parse_fetch(body: &[u8]) -> Result<(u32, u64, Option<String>, u32), FrameError> {
    if body.len() < 18 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let from = be_u64(&body[4..12]);
    let group_len = be_u16(&body[12..14]) as usize;
    let max_records = be_u32(&body[14..18]);
    if 18 + group_len != body.len() || group_len > MAX_GROUP_LEN {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: max_records as usize,
        });
    }
    let group = if group_len == 0 {
        None
    } else {
        Some(String::from_utf8_lossy(&body[18..]).into_owned())
    };
    if from == u64::MAX && group.is_none() {
        return Err(FrameError::EmptyKey);
    }
    if max_records == 0 || max_records > MAX_FETCH_RECORDS {
        return Err(FrameError::InvalidFrameLength {
            frame_len: max_records as usize,
        });
    }
    Ok((partition, from, group, max_records))
}

pub fn parse_commit(body: &[u8]) -> Result<(u32, u64, String), FrameError> {
    if body.len() < 14 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let offset = be_u64(&body[4..12]);
    let group_len = be_u16(&body[12..14]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || 14 + group_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: 0,
        });
    }
    Ok((
        partition,
        offset,
        String::from_utf8_lossy(&body[14..]).into_owned(),
    ))
}

fn frame_wrap(opcode: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(opcode);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

pub fn encode_join_group(partition: u32, group: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 2 + group.len());
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    frame_wrap(OP_JOIN_GROUP, &body)
}

pub fn parse_join_group(body: &[u8]) -> Result<(u32, String), FrameError> {
    if body.len() < 6 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let group_len = be_u16(&body[4..6]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || 6 + group_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: 0,
        });
    }
    Ok((partition, String::from_utf8_lossy(&body[6..]).into_owned()))
}

pub fn encode_reliable_fetch(
    partition: u32,
    generation: u64,
    max_records: u32,
    group: &str,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 8 + 4 + 2 + group.len());
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&generation.to_be_bytes());
    body.extend_from_slice(&max_records.to_be_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    frame_wrap(OP_RELIABLE_FETCH, &body)
}

pub fn parse_reliable_fetch(body: &[u8]) -> Result<(u32, u64, u32, String), FrameError> {
    if body.len() < 18 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let generation = be_u64(&body[4..12]);
    let max_records = be_u32(&body[12..16]);
    let group_len = be_u16(&body[16..18]) as usize;
    if group_len == 0
        || group_len > MAX_GROUP_LEN
        || 18 + group_len != body.len()
        || max_records == 0
        || max_records > MAX_FETCH_RECORDS
    {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: max_records as usize,
        });
    }
    Ok((
        partition,
        generation,
        max_records,
        String::from_utf8_lossy(&body[18..]).into_owned(),
    ))
}

pub fn encode_delivery_ack(
    partition: u32,
    generation: u64,
    delivery_id: u64,
    offset: u64,
    group: &str,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 8 + 8 + 8 + 2 + group.len());
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&generation.to_be_bytes());
    body.extend_from_slice(&delivery_id.to_be_bytes());
    body.extend_from_slice(&offset.to_be_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    frame_wrap(OP_DELIVERY_ACK, &body)
}

pub fn encode_delivery_nack(
    partition: u32,
    generation: u64,
    delivery_id: u64,
    offset: u64,
    group: &str,
    reason: &str,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 8 + 8 + 8 + 2 + group.len() + 2 + reason.len());
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&generation.to_be_bytes());
    body.extend_from_slice(&delivery_id.to_be_bytes());
    body.extend_from_slice(&offset.to_be_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    body.extend_from_slice(&(reason.len() as u16).to_be_bytes());
    body.extend_from_slice(reason.as_bytes());
    frame_wrap(OP_DELIVERY_NACK, &body)
}

pub fn parse_delivery_ack(body: &[u8]) -> Result<(u32, u64, u64, u64, String), FrameError> {
    if body.len() < 30 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let generation = be_u64(&body[4..12]);
    let delivery_id = be_u64(&body[12..20]);
    let offset = be_u64(&body[20..28]);
    let group_len = be_u16(&body[28..30]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || 30 + group_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: 0,
        });
    }
    Ok((
        partition,
        generation,
        delivery_id,
        offset,
        String::from_utf8_lossy(&body[30..]).into_owned(),
    ))
}

pub fn parse_delivery_nack(
    body: &[u8],
) -> Result<(u32, u64, u64, u64, String, String), FrameError> {
    if body.len() < 30 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition = be_u32(&body[0..4]);
    let generation = be_u64(&body[4..12]);
    let delivery_id = be_u64(&body[12..20]);
    let offset = be_u64(&body[20..28]);
    let group_len = be_u16(&body[28..30]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || body.len() < 30 + group_len + 2 {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: 0,
        });
    }
    let group_end = 30 + group_len;
    let reason_len = be_u16(&body[group_end..group_end + 2]) as usize;
    if reason_len > 255 || group_end + 2 + reason_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: reason_len,
        });
    }
    Ok((
        partition,
        generation,
        delivery_id,
        offset,
        String::from_utf8_lossy(&body[30..group_end]).into_owned(),
        String::from_utf8_lossy(&body[group_end + 2..]).into_owned(),
    ))
}

pub fn encode_join_group_v2(partition_count: u32, member: &str, group: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 2 + member.len() + 2 + group.len());
    body.extend_from_slice(&partition_count.to_be_bytes());
    body.extend_from_slice(&(member.len() as u16).to_be_bytes());
    body.extend_from_slice(member.as_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    frame_wrap(OP_JOIN_GROUP_V2, &body)
}

pub fn parse_join_group_v2(body: &[u8]) -> Result<(u32, String, String), FrameError> {
    if body.len() < 8 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let partition_count = be_u32(&body[0..4]);
    let member_len = be_u16(&body[4..6]) as usize;
    if partition_count == 0
        || partition_count > MAX_PARTITIONS
        || member_len == 0
        || member_len > MAX_GROUP_LEN
        || body.len() < 6 + member_len + 2
    {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: member_len,
            value_len: partition_count as usize,
        });
    }
    let member_end = 6 + member_len;
    let group_len = be_u16(&body[member_end..member_end + 2]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || member_end + 2 + group_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: member_len,
        });
    }
    Ok((
        partition_count,
        String::from_utf8_lossy(&body[6..member_end]).into_owned(),
        String::from_utf8_lossy(&body[member_end + 2..]).into_owned(),
    ))
}

pub fn encode_heartbeat(epoch: u64, member: &str, group: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(8 + 2 + member.len() + 2 + group.len());
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&(member.len() as u16).to_be_bytes());
    body.extend_from_slice(member.as_bytes());
    body.extend_from_slice(&(group.len() as u16).to_be_bytes());
    body.extend_from_slice(group.as_bytes());
    body
}

pub fn encode_heartbeat_frame(epoch: u64, member: &str, group: &str) -> Vec<u8> {
    frame_wrap(OP_HEARTBEAT, &encode_heartbeat(epoch, member, group))
}

pub fn encode_leave_group(epoch: u64, member: &str, group: &str) -> Vec<u8> {
    frame_wrap(OP_LEAVE_GROUP, &encode_heartbeat(epoch, member, group))
}

pub fn parse_heartbeat(body: &[u8]) -> Result<(u64, String, String), FrameError> {
    if body.len() < 12 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let epoch = be_u64(&body[0..8]);
    let member_len = be_u16(&body[8..10]) as usize;
    if member_len == 0 || member_len > MAX_GROUP_LEN || body.len() < 10 + member_len + 2 {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: member_len,
            value_len: 0,
        });
    }
    let member_end = 10 + member_len;
    let group_len = be_u16(&body[member_end..member_end + 2]) as usize;
    if group_len == 0 || group_len > MAX_GROUP_LEN || member_end + 2 + group_len != body.len() {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: group_len,
            value_len: member_len,
        });
    }
    Ok((
        epoch,
        String::from_utf8_lossy(&body[10..member_end]).into_owned(),
        String::from_utf8_lossy(&body[member_end + 2..]).into_owned(),
    ))
}

pub fn encode_group_response(opcode: u8, epoch: u64, owned: &[u32], status: u8) -> Vec<u8> {
    encode_group_response_v2(
        opcode,
        epoch,
        &owned.iter().map(|p| (*p, 0u64)).collect::<Vec<_>>(),
        status,
    )
}

/// Group response carrying per-partition generations. Fetch/ack/nack
/// frames require the generation for fencing, but the legacy response
/// (epoch + owned partitions + status) gave clients no way to learn
/// it over the wire — in cluster mode that made reliable fetch
/// impossible after a join. This v2 layout appends, after the status
/// byte, count (partition u32, generation u64) pairs in the same
/// order as owned. parse_group_response accepts both forms.
pub fn encode_group_response_v2(
    opcode: u8,
    epoch: u64,
    owned: &[(u32, u64)],
    status: u8,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(8 + 4 + owned.len() * 4 + 1 + owned.len() * 12);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&(owned.len() as u32).to_be_bytes());
    for (partition, _) in owned {
        body.extend_from_slice(&partition.to_be_bytes());
    }
    body.push(status);
    for (partition, generation) in owned {
        body.extend_from_slice(&partition.to_be_bytes());
        body.extend_from_slice(&generation.to_be_bytes());
    }
    frame_wrap(opcode, &body)
}

pub fn parse_group_response(body: &[u8]) -> Result<(u64, Vec<u32>, u8), FrameError> {
    if body.len() < 13 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let epoch = be_u64(&body[0..8]);
    let count = be_u32(&body[8..12]) as usize;
    let legacy_len = 12 + count * 4 + 1;
    if body.len() != legacy_len && body.len() != legacy_len + count * 12 {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: count,
            value_len: 0,
        });
    }
    let mut owned = Vec::with_capacity(count);
    for i in 0..count {
        owned.push(be_u32(&body[12 + i * 4..16 + i * 4]));
    }
    Ok((epoch, owned, body[12 + count * 4]))
}

/// Parse a v2 group response, returning (epoch, owned with generations,
/// status). Accepts the legacy layout too (generations default to 0).
#[allow(clippy::type_complexity)]
pub fn parse_group_response_v2(body: &[u8]) -> Result<(u64, Vec<(u32, u64)>, u8), FrameError> {
    if body.len() < 13 {
        return Err(FrameError::InvalidFrameLength {
            frame_len: body.len(),
        });
    }
    let epoch = be_u64(&body[0..8]);
    let count = be_u32(&body[8..12]) as usize;
    let legacy_len = 12 + count * 4 + 1;
    if body.len() != legacy_len && body.len() != legacy_len + count * 12 {
        return Err(FrameError::InconsistentLengths {
            frame_len: body.len(),
            key_len: count,
            value_len: 0,
        });
    }
    let status = body[12 + count * 4];
    let mut owned = Vec::with_capacity(count);
    for i in 0..count {
        let partition = be_u32(&body[12 + i * 4..16 + i * 4]);
        let generation = if body.len() == legacy_len {
            0
        } else {
            let base = legacy_len + i * 12;
            be_u64(&body[base + 4..base + 12])
        };
        owned.push((partition, generation));
    }
    Ok((epoch, owned, status))
}

pub fn encode_join_ack(partition: u32, generation: u64, committed: u64, status: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 8 + 8 + 1);
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&generation.to_be_bytes());
    body.extend_from_slice(&committed.to_be_bytes());
    body.push(status);
    frame_wrap(OP_JOIN_ACK, &body)
}

pub fn encode_delivery_response(opcode: u8, partition: u32, committed: u64, status: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + 8 + 1);
    body.extend_from_slice(&partition.to_be_bytes());
    body.extend_from_slice(&committed.to_be_bytes());
    body.push(status);
    frame_wrap(opcode, &body)
}

// ---------------------------------------------------------------------------
// Producer dedup state, persisted in a small append-only journal next to the
// commit journal. Each entry maps (producer_id, producer_seq) -> global
// sequence and is synced BEFORE the ProduceAck is sent, so a duplicate
// retry after a crash still resolves to the original global sequence.
// Only the last committed seq per producer is strictly required; we keep the
// full map in memory (bounded by number of records — same order as storage)
// and the journal is replayed on open to rebuild it.
// ---------------------------------------------------------------------------

const DEDUP_FILE: &str = "producer-dedup.journal";
const DEDUP_VERSION: u8 = 1;
/// len(4) + version(1) + crc(4) + producer_id(2) + producer_seq(8) + global(8)
pub const DEDUP_ENTRY_BYTES: usize = 4 + 1 + 4 + 2 + 8 + 8;

fn encode_dedup_entry(producer_id: u16, producer_seq: u64, global: u64) -> Vec<u8> {
    let after_len = DEDUP_ENTRY_BYTES - 4;
    let mut crc_data = Vec::with_capacity(after_len - 4);
    crc_data.push(DEDUP_VERSION);
    crc_data.extend_from_slice(&producer_id.to_be_bytes());
    crc_data.extend_from_slice(&producer_seq.to_be_bytes());
    crc_data.extend_from_slice(&global.to_be_bytes());
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(DEDUP_ENTRY_BYTES);
    out.extend_from_slice(&(after_len as u32).to_be_bytes());
    out.extend_from_slice(&crc_data[..1]);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&crc_data[1..]);
    out
}

#[derive(Debug)]
pub enum DedupVerdict {
    /// New record: caller should admit it, then call `record`.
    Accept,
    /// Already committed: ack with the original global sequence.
    Duplicate { global_sequence: u64 },
    /// producer_seq is ahead of expected (gap): store nothing.
    OutOfOrder { expected: u64 },
}

pub struct DedupStore {
    #[allow(dead_code)]
    path: PathBuf,
    file: Option<File>,
    last_seq: HashMap<u16, u64>,
    by_seq: HashMap<(u16, u64), u64>,
}

impl DedupStore {
    pub async fn open(root: &Path) -> Result<Self, crate::storage::StorageError> {
        use crate::storage::StorageError;
        tokio::fs::create_dir_all(root).await?;
        let path = root.join(DEDUP_FILE);
        let existed = path.exists();
        let mut store = Self {
            path: path.clone(),
            file: None,
            last_seq: HashMap::new(),
            by_seq: HashMap::new(),
        };
        if !existed {
            File::create(&path).await?;
            store.file = Some(
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await?,
            );
            return Ok(store);
        }
        let file_len = tokio::fs::metadata(&path).await?.len();
        let mut file = File::open(&path).await?;
        let mut offset: u64 = 0;
        let mut torn: Option<u64> = None;
        while offset < file_len {
            if file_len - offset < DEDUP_ENTRY_BYTES as u64 {
                torn = Some(offset);
                break;
            }
            let mut buf = [0u8; DEDUP_ENTRY_BYTES];
            let mut filled = 0;
            while filled < buf.len() {
                match file.read(&mut buf[filled..]).await {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            if filled < buf.len() {
                torn = Some(offset);
                break;
            }
            let is_final = offset + DEDUP_ENTRY_BYTES as u64 >= file_len;
            let entry_len = be_u32(&buf[0..4]) as usize;
            let version = buf[4];
            let stored_crc = be_u32(&buf[5..9]);
            let mut crc_data = Vec::with_capacity(DEDUP_ENTRY_BYTES - 9);
            crc_data.push(version);
            crc_data.extend_from_slice(&buf[9..]);
            if entry_len != DEDUP_ENTRY_BYTES - 4
                || version != DEDUP_VERSION
                || crc32(&crc_data) != stored_crc
            {
                if is_final {
                    torn = Some(offset);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "producer dedup journal corrupt",
                });
            }
            let producer_id = be_u16(&buf[9..11]);
            let producer_seq = be_u64(&buf[11..19]);
            let global = be_u64(&buf[19..27]);
            store.by_seq.insert((producer_id, producer_seq), global);
            let last = store.last_seq.entry(producer_id).or_insert(0);
            if producer_seq > *last {
                *last = producer_seq;
            }
            offset += DEDUP_ENTRY_BYTES as u64;
        }
        if let Some(valid_end) = torn {
            let f = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?;
            f.set_len(valid_end).await?;
            f.sync_all().await?;
        }
        store.file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .await?,
        );
        Ok(store)
    }

    /// Check a producer sequence. On `Accept` the sequence is *reserved*
    /// in memory (advancing the expected cursor) so pipelined sends from
    /// the same producer validate in order before the coordinator records
    /// the durable mapping. A reservation is not durable: after a crash
    /// only `record`ed mappings survive, and unacked retries re-accept.
    /// Assumes at most one in-flight message per producer otherwise.
    pub fn check(&mut self, producer_id: u16, producer_seq: u64) -> DedupVerdict {
        if let Some(global) = self.by_seq.get(&(producer_id, producer_seq)) {
            return DedupVerdict::Duplicate {
                global_sequence: *global,
            };
        }
        let expected = self
            .last_seq
            .get(&producer_id)
            .map(|l| l.saturating_add(1))
            .unwrap_or(0);
        if producer_seq != expected {
            return DedupVerdict::OutOfOrder { expected };
        }
        self.last_seq.insert(producer_id, producer_seq);
        DedupVerdict::Accept
    }

    /// Persist (write + sync) the mapping. Must be called after the record's
    /// global sequence is durable and before its ack is sent.
    pub async fn record(
        &mut self,
        producer_id: u16,
        producer_seq: u64,
        global: u64,
    ) -> Result<(), crate::storage::StorageError> {
        let bytes = encode_dedup_entry(producer_id, producer_seq, global);
        let file = self.file.as_mut().expect("dedup file open");
        file.write_all(&bytes).await?;
        file.sync_all().await?;
        self.by_seq.insert((producer_id, producer_seq), global);
        self.last_seq.insert(producer_id, producer_seq);
        Ok(())
    }

    /// Persist a whole retirement batch of mappings with ONE write+sync.
    /// Same durability rule as `record`: every mapping in the batch is
    /// durable before this returns, and callers ack only after it returns.
    pub async fn record_batch(
        &mut self,
        entries: &[(u16, u64, u64)],
    ) -> Result<(), crate::storage::StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(entries.len() * DEDUP_ENTRY_BYTES);
        for &(producer_id, producer_seq, global) in entries {
            buf.extend_from_slice(&encode_dedup_entry(producer_id, producer_seq, global));
        }
        let file = self.file.as_mut().expect("dedup file open");
        file.write_all(&buf).await?;
        file.sync_all().await?;
        for &(producer_id, producer_seq, global) in entries {
            self.by_seq.insert((producer_id, producer_seq), global);
            self.last_seq.insert(producer_id, producer_seq);
        }
        Ok(())
    }

    pub fn last_seq(&self, producer_id: u16) -> Option<u64> {
        self.last_seq.get(&producer_id).copied()
    }

    /// Issue #15: seed in-memory dedup state from unified-journal recovery
    /// (and from entries appended since open) WITHOUT writing the legacy
    /// dedup file — the mapping is already durable in the commit journal.
    /// Legacy-file state loaded at `open` is preserved; journal mappings
    /// for the same (producer, seq) must agree (same global sequence), or
    /// recovery is inconsistent and this returns Err.
    pub fn seed_from_journal(
        &mut self,
        mappings: &[((u16, u64), u64)],
    ) -> Result<(), crate::storage::StorageError> {
        for &((pid, pseq), global) in mappings {
            if let Some(existing) = self.by_seq.get(&(pid, pseq)) {
                if *existing != global {
                    return Err(crate::storage::StorageError::Corruption {
                        path: self.path.clone(),
                        byte_offset: 0,
                        reason: "journal dedup mapping disagrees with legacy dedup file",
                    });
                }
                continue;
            }
            self.by_seq.insert((pid, pseq), global);
            let last = self.last_seq.entry(pid).or_insert(0);
            if pseq > *last {
                *last = pseq;
            }
        }
        Ok(())
    }

    /// In-memory-only record (Issue #15): durability already established
    /// by the unified journal sync; this just mirrors the mapping into
    /// the dedup maps so subsequent `check` calls see it.
    pub fn record_in_memory(&mut self, producer_id: u16, producer_seq: u64, global: u64) {
        self.by_seq.insert((producer_id, producer_seq), global);
        // Monotonic (CodeRabbit #23 major): committing seq N must not lower
        // the cursor below a later reservation, or an in-flight retry of
        // N+1 would be re-accepted, double-journaled, and then make
        // seed_from_journal fail on every restart.
        let last = self.last_seq.entry(producer_id).or_insert(0);
        if producer_seq > *last {
            *last = producer_seq;
        }
    }
}

#[cfg(test)]
mod group_response_tests {
    use super::*;
    #[test]
    fn group_response_v2_roundtrips_generations_and_legacy_parse() {
        let frame = encode_group_response_v2(
            OP_JOIN_GROUP_V2_RESPONSE,
            7,
            &[(0, 11), (2, 13)],
            DELIVERY_OK,
        );
        let (epoch, owned, status) = parse_group_response_v2(&frame[5..]).unwrap();
        assert_eq!(epoch, 7);
        assert_eq!(owned, vec![(0, 11), (2, 13)]);
        assert_eq!(status, DELIVERY_OK);
        // Legacy parser still accepts the extended layout.
        let (epoch, partitions, status) = parse_group_response(&frame[5..]).unwrap();
        assert_eq!((epoch, partitions, status), (7, vec![0, 2], DELIVERY_OK));
        // Legacy layout parses with zero generations.
        let legacy = encode_group_response(OP_HEARTBEAT_RESPONSE, 3, &[1], DELIVERY_OK);
        let (_, owned, _) = parse_group_response_v2(&legacy[5..]).unwrap();
        assert_eq!(owned, vec![(1, 0)]);
    }
}
