//! Append-only Write-Ahead Log (WAL) with CRC32-checksummed records and
//! configurable durability (`fsync`) policies.
//!
//! Wire format per record:
//! ```text
//! +----------------+------------+------------------------------------------+
//! | payload_len u32| crc32 u32  | payload: [kind u8][seq u64][klen][vlen]  |
//! | (little-endian)| (LE)       |          [key bytes...][val bytes...]    |
//! +----------------+------------+------------------------------------------+
//! ```

use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};
use tracing::warn;

use crate::error::{Result, StorageError};
use crate::fs::{StorageBackend, StorageFile};

const HEADER_LEN: usize = 8; // payload_len (4) + crc32 (4)
const PAYLOAD_FIXED_LEN: usize = 1 + 8 + 4 + 4; // kind + seq + klen + vlen

/// Operation kind stored in a WAL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WalOpKind {
    /// Insert or overwrite a key with a value.
    Put = 0,
    /// Delete a key (tombstone).
    Delete = 1,
}

impl WalOpKind {
    fn from_u8(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Put),
            1 => Ok(Self::Delete),
            other => Err(StorageError::Corruption {
                context: "wal",
                detail: format!("unknown WAL op kind {other}"),
            }),
        }
    }
}

/// A decoded WAL entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    /// Monotonic sequence number.
    pub seq: u64,
    /// Operation kind.
    pub kind: WalOpKind,
    /// Key bytes.
    pub key: Bytes,
    /// Value bytes (empty for `Delete`).
    pub value: Bytes,
}

/// Configurable `fsync` policy for the WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FsyncPolicy {
    /// Sync to durable storage after every write/batch call (safest, required for Raft/banking defaults).
    #[default]
    EveryWrite,
    /// Sync after every `N` records written.
    BatchRecords(usize),
    /// Sync once at least `N` un-synced bytes have been buffered (suitable for periodic interval flushers).
    IntervalBytes(usize),
    /// Never call `sync` automatically (rely on OS page cache or explicit `sync()` calls).
    Never,
}

/// Statistics returned by WAL recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalRecoveryReport {
    /// Number of valid checksummed records recovered.
    pub valid_records: usize,
    /// Byte offset where valid records ended (bytes beyond this were torn tail).
    pub valid_bytes: u64,
    /// Number of trailing torn bytes discarded.
    pub discarded_tail_bytes: u64,
}

/// Append-only WAL writer over an abstract [`StorageFile`].
pub struct WalWriter<F: StorageFile> {
    file: F,
    policy: FsyncPolicy,
    unsynced_records: usize,
    unsynced_bytes: usize,
    bytes_written: u64,
}

impl<F: StorageFile> WalWriter<F> {
    /// Opens or wraps a [`StorageFile`] as a WAL writer.
    pub fn new(file: F, policy: FsyncPolicy) -> Result<Self> {
        let bytes_written = file.len()?;
        Ok(Self {
            file,
            policy,
            unsynced_records: 0,
            unsynced_bytes: 0,
            bytes_written,
        })
    }

    /// Total bytes written to this WAL file so far.
    #[must_use]
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Encodes and appends a batch of records, applying the configured [`FsyncPolicy`].
    pub fn append_batch(&mut self, records: &[WalRecord]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let estimated_len: usize = records
            .iter()
            .map(|r| HEADER_LEN + PAYLOAD_FIXED_LEN + r.key.len() + r.value.len())
            .sum();
        let mut buf = BytesMut::with_capacity(estimated_len);
        for rec in records {
            encode_record_into(rec, &mut buf)?;
        }

        self.file.append(&buf)?;
        self.bytes_written += buf.len() as u64;
        self.unsynced_records += records.len();
        self.unsynced_bytes += buf.len();

        let should_sync = match self.policy {
            FsyncPolicy::EveryWrite => true,
            FsyncPolicy::BatchRecords(n) => self.unsynced_records >= n.max(1),
            FsyncPolicy::IntervalBytes(n) => self.unsynced_bytes >= n.max(1),
            FsyncPolicy::Never => false,
        };
        if should_sync {
            self.sync()?;
        }
        Ok(())
    }

    /// Appends a single record to the WAL.
    pub fn append(&mut self, record: &WalRecord) -> Result<()> {
        self.append_batch(std::slice::from_ref(record))
    }

    /// Forces an immediate durability barrier (`fsync`).
    pub fn sync(&mut self) -> Result<()> {
        self.file.sync()?;
        self.unsynced_records = 0;
        self.unsynced_bytes = 0;
        Ok(())
    }
}

/// Encodes a single [`WalRecord`] into `buf`.
pub fn encode_record_into(rec: &WalRecord, buf: &mut BytesMut) -> Result<()> {
    let key_len = u32::try_from(rec.key.len())
        .map_err(|_| StorageError::InvalidArgument("WAL key exceeds u32::MAX".to_string()))?;
    let val_len = u32::try_from(rec.value.len())
        .map_err(|_| StorageError::InvalidArgument("WAL value exceeds u32::MAX".to_string()))?;
    let payload_len = u32::try_from(PAYLOAD_FIXED_LEN + rec.key.len() + rec.value.len())
        .map_err(|_| StorageError::InvalidArgument("WAL record exceeds u32::MAX".to_string()))?;

    let mut payload = BytesMut::with_capacity(payload_len as usize);
    payload.put_u8(rec.kind as u8);
    payload.put_u64_le(rec.seq);
    payload.put_u32_le(key_len);
    payload.put_u32_le(val_len);
    payload.extend_from_slice(&rec.key);
    payload.extend_from_slice(&rec.value);

    let crc = crc32fast::hash(&payload);
    buf.put_u32_le(payload_len);
    buf.put_u32_le(crc);
    buf.extend_from_slice(&payload);
    Ok(())
}

/// Replays a WAL file from a [`StorageBackend`], verifying CRC32 checksums and
/// discarding any trailing torn write at the tail.
///
/// Mid-file checksum mismatches (where complete valid-looking frames follow or
/// corruption occurs before EOF) return [`StorageError::Corruption`].
pub fn replay_wal<B: StorageBackend>(
    backend: &B,
    name: &str,
) -> Result<(Vec<WalRecord>, WalRecoveryReport)> {
    let file = backend.open_read(name)?;
    let data = file.read_all()?;
    decode_wal_stream(&data)
}

/// Decodes a byte buffer containing concatenated WAL records, discarding torn tail
/// writes and flagging mid-stream corruption.
pub fn decode_wal_stream(data: &Bytes) -> Result<(Vec<WalRecord>, WalRecoveryReport)> {
    let total_len = data.len();
    let mut offset = 0usize;
    let mut records = Vec::new();

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < HEADER_LEN {
            warn!(
                offset,
                remaining, "discarding torn WAL header bytes at tail during recovery"
            );
            break;
        }

        let payload_len = u32::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]) as usize;
        let expected_crc = u32::from_le_bytes([
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ]);

        if payload_len < PAYLOAD_FIXED_LEN {
            if remaining <= HEADER_LEN + PAYLOAD_FIXED_LEN {
                warn!(
                    offset,
                    payload_len, "discarding torn WAL record with invalid length at tail"
                );
                break;
            }
            return Err(StorageError::Corruption {
                context: "wal",
                detail: format!("invalid WAL payload_len {payload_len} at offset {offset}"),
            });
        }

        let Some(record_end) = offset.checked_add(HEADER_LEN + payload_len) else {
            return Err(StorageError::Corruption {
                context: "wal",
                detail: format!("WAL record length overflow at offset {offset}"),
            });
        };

        if record_end > total_len {
            warn!(
                offset,
                expected_end = record_end,
                total_len,
                "discarding truncated WAL record at tail during recovery"
            );
            break;
        }

        let payload_range: Range<usize> = (offset + HEADER_LEN)..record_end;
        let payload = &data[payload_range.clone()];
        let actual_crc = crc32fast::hash(payload);

        if actual_crc != expected_crc {
            if record_end == total_len {
                warn!(
                    offset,
                    expected_crc,
                    actual_crc,
                    "discarding trailing WAL record with checksum mismatch (torn write)"
                );
                break;
            }
            return Err(StorageError::Corruption {
                context: "wal",
                detail: format!(
                    "CRC32 mismatch at offset {offset}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
                ),
            });
        }

        let kind = WalOpKind::from_u8(payload[0])?;
        let seq =
            u64::from_le_bytes(
                payload[1..9]
                    .try_into()
                    .map_err(|_| StorageError::Corruption {
                        context: "wal",
                        detail: "failed to read sequence number".to_string(),
                    })?,
            );
        let key_len =
            u32::from_le_bytes(
                payload[9..13]
                    .try_into()
                    .map_err(|_| StorageError::Corruption {
                        context: "wal",
                        detail: "failed to read key length".to_string(),
                    })?,
            ) as usize;
        let val_len = u32::from_le_bytes(payload[13..17].try_into().map_err(|_| {
            StorageError::Corruption {
                context: "wal",
                detail: "failed to read value length".to_string(),
            }
        })?) as usize;

        if PAYLOAD_FIXED_LEN + key_len + val_len != payload_len {
            return Err(StorageError::Corruption {
                context: "wal",
                detail: format!(
                    "WAL inner lengths ({key_len} + {val_len}) do not match payload_len {payload_len}"
                ),
            });
        }

        let key_start = payload_range.start + PAYLOAD_FIXED_LEN;
        let key_end = key_start + key_len;
        let val_end = key_end + val_len;

        records.push(WalRecord {
            seq,
            kind,
            key: data.slice(key_start..key_end),
            value: data.slice(key_end..val_end),
        });

        offset = record_end;
    }

    let report = WalRecoveryReport {
        valid_records: records.len(),
        valid_bytes: offset as u64,
        discarded_tail_bytes: (total_len - offset) as u64,
    };
    Ok((records, report))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::LocalFsStorage;

    #[test]
    fn wal_roundtrip_and_torn_tail_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalFsStorage::open(dir.path()).unwrap();

        let rec1 = WalRecord {
            seq: 1,
            kind: WalOpKind::Put,
            key: Bytes::from_static(b"acct:1"),
            value: Bytes::from_static(b"1000"),
        };
        let rec2 = WalRecord {
            seq: 2,
            kind: WalOpKind::Delete,
            key: Bytes::from_static(b"acct:2"),
            value: Bytes::new(),
        };

        {
            let file = backend.create_or_append("wal-0001.log").unwrap();
            let mut wal = WalWriter::new(file, FsyncPolicy::EveryWrite).unwrap();
            wal.append(&rec1).unwrap();
            wal.append(&rec2).unwrap();
        }

        // Append partial torn bytes simulating crash mid-write of record 3.
        {
            let mut file = backend.create_or_append("wal-0001.log").unwrap();
            file.append(&[0x20, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x00, 0x01])
                .unwrap();
        }

        let (recovered, report) = replay_wal(&backend, "wal-0001.log").unwrap();
        assert_eq!(recovered, vec![rec1, rec2]);
        assert_eq!(report.valid_records, 2);
        assert_eq!(report.discarded_tail_bytes, 10);
    }

    #[test]
    fn wal_detects_mid_file_bit_flip() {
        let mut buf = BytesMut::new();
        for seq in 1..=3 {
            encode_record_into(
                &WalRecord {
                    seq,
                    kind: WalOpKind::Put,
                    key: Bytes::from(format!("key:{seq}")),
                    value: Bytes::from(format!("val:{seq}")),
                },
                &mut buf,
            )
            .unwrap();
        }
        // Flip a bit in the first record's payload (before the final record).
        buf[12] ^= 0x01;
        let err = decode_wal_stream(&buf.freeze()).unwrap_err();
        assert!(matches!(
            err,
            StorageError::Corruption { context: "wal", .. }
        ));
    }
}
