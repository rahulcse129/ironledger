//! Custom length-prefixed, CRC32-checksummed, explicitly versioned binary wire
//! framing for node-to-node Raft RPC (NW-3).
//!
//! Frame layout (12-byte header + payload):
//! ```text
//! +------------+--------------+----------------+------------+--------------------+
//! | magic (2B) | version (u16)| payload_len u32| crc32 u32  | bincode(envelope)  |
//! |   "IL"     |  (LE, v=1)   | (LE, max 64MiB)| (LE)       |                    |
//! +------------+--------------+----------------+------------+--------------------+
//! ```

use bytes::{BufMut, BytesMut};
use il_raft::{NodeId, RaftMessage};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Frame magic bytes.
pub const WIRE_MAGIC: [u8; 2] = *b"IL";
/// Current node-to-node wire protocol version.
pub const WIRE_VERSION: u16 = 1;
/// Hard safety cap on a single RPC frame (64 MiB, accommodating large `InstallSnapshot`).
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const HEADER_LEN: usize = 12;

/// Node-to-node RPC envelope sent over persistent TCP streams.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeEnvelope {
    /// Sender node ID.
    pub from: NodeId,
    /// Raft RPC payload.
    pub msg: RaftMessage,
}

/// Errors produced by binary wire framing and decoding.
#[derive(Debug, Error)]
pub enum WireError {
    /// Underlying async stream I/O error.
    #[error("wire I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Invalid magic bytes in frame header.
    #[error("invalid frame magic: expected {WIRE_MAGIC:?}, got {0:?}")]
    InvalidMagic([u8; 2]),
    /// Unsupported wire protocol version.
    #[error("unsupported wire protocol version: {0}")]
    UnsupportedVersion(u16),
    /// Frame exceeds `MAX_FRAME_BYTES`.
    #[error("frame payload length {0} exceeds maximum {MAX_FRAME_BYTES}")]
    FrameTooLarge(usize),
    /// Payload CRC32 mismatch.
    #[error("frame CRC32 mismatch: expected {expected:#010x}, got {actual:#010x}")]
    ChecksumMismatch {
        /// Expected CRC32 from header.
        expected: u32,
        /// Computed CRC32 of payload.
        actual: u32,
    },
    /// Bincode serialization/deserialization error.
    #[error("wire codec error: {0}")]
    Codec(#[from] bincode::Error),
}

/// Encodes a [`NodeEnvelope`] into a versioned, checksummed binary frame.
pub fn encode_frame(envelope: &NodeEnvelope) -> Result<Vec<u8>, WireError> {
    let payload = bincode::serialize(envelope)?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(payload.len()));
    }
    let crc = crc32fast::hash(&payload);
    let len_u32 =
        u32::try_from(payload.len()).map_err(|_| WireError::FrameTooLarge(payload.len()))?;

    let mut out = BytesMut::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&WIRE_MAGIC);
    out.put_u16_le(WIRE_VERSION);
    out.put_u32_le(len_u32);
    out.put_u32_le(crc);
    out.extend_from_slice(&payload);
    Ok(out.to_vec())
}

/// Decodes a complete binary frame buffer into a [`NodeEnvelope`].
pub fn decode_frame(frame: &[u8]) -> Result<NodeEnvelope, WireError> {
    if frame.len() < HEADER_LEN {
        return Err(WireError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "frame shorter than 12-byte header",
        )));
    }
    let magic = [frame[0], frame[1]];
    if magic != WIRE_MAGIC {
        return Err(WireError::InvalidMagic(magic));
    }
    let version = u16::from_le_bytes([frame[2], frame[3]]);
    if version != WIRE_VERSION {
        return Err(WireError::UnsupportedVersion(version));
    }
    let payload_len = u32::from_le_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
    if payload_len > MAX_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(payload_len));
    }
    let expected_crc = u32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]);
    let payload = &frame[HEADER_LEN..];
    if payload.len() != payload_len {
        return Err(WireError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "frame payload length mismatch",
        )));
    }
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != expected_crc {
        return Err(WireError::ChecksumMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    Ok(bincode::deserialize(payload)?)
}

/// Writes one framed [`NodeEnvelope`] onto an async writer and flushes it.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    envelope: &NodeEnvelope,
) -> Result<(), WireError> {
    let bytes = encode_frame(envelope)?;
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads and verifies one framed [`NodeEnvelope`] from an async reader.
/// Returns `Ok(None)` on clean EOF before the header.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<NodeEnvelope>, WireError> {
    let mut header = [0u8; HEADER_LEN];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(WireError::Io(e)),
    }

    let magic = [header[0], header[1]];
    if magic != WIRE_MAGIC {
        return Err(WireError::InvalidMagic(magic));
    }
    let version = u16::from_le_bytes([header[2], header[3]]);
    if version != WIRE_VERSION {
        return Err(WireError::UnsupportedVersion(version));
    }
    let payload_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if payload_len > MAX_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(payload_len));
    }
    let expected_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);

    let mut payload = vec![0u8; payload_len];
    reader.read_exact(&mut payload).await?;

    let actual_crc = crc32fast::hash(&payload);
    if actual_crc != expected_crc {
        return Err(WireError::ChecksumMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    Ok(Some(bincode::deserialize(&payload)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use il_raft::RequestVoteReq;

    #[test]
    fn wire_frame_roundtrip_and_version_crc_checks() {
        let env = NodeEnvelope {
            from: 2,
            msg: RaftMessage::RequestVoteReq(RequestVoteReq {
                term: 7,
                candidate_id: 2,
                last_log_index: 42,
                last_log_term: 6,
                pre_vote: true,
            }),
        };
        let mut frame = encode_frame(&env).unwrap();
        assert_eq!(decode_frame(&frame).unwrap(), env);

        // Corrupt version.
        let mut bad_ver = frame.clone();
        bad_ver[2] = 99;
        assert!(matches!(
            decode_frame(&bad_ver),
            Err(WireError::UnsupportedVersion(_))
        ));

        // Corrupt payload bit.
        let last = frame.len() - 1;
        frame[last] ^= 0x01;
        assert!(matches!(
            decode_frame(&frame),
            Err(WireError::ChecksumMismatch { .. })
        ));
    }
}
