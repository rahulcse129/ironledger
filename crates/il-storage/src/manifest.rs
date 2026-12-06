//! Atomic Manifest file tracking live SSTables, levels, WAL ID, and sequence numbers.

use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};

use crate::error::{Result, StorageError};
use crate::fs::{StorageBackend, StorageFile};
use crate::sstable::SstableMeta;

/// Canonical manifest filename.
pub const MANIFEST_FILE: &str = "MANIFEST";
/// Temporary manifest filename used during atomic write + rename.
pub const MANIFEST_TMP_FILE: &str = "MANIFEST.tmp";
const MANIFEST_MAGIC: &[u8; 4] = b"ILMF";
const MANIFEST_VERSION: u32 = 1;

/// Durable metadata snapshot of the LSM storage engine state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Manifest schema version.
    pub version: u32,
    /// Next file ID to allocate for SSTables and WAL segments.
    pub next_file_id: u64,
    /// Currently active WAL segment ID.
    pub active_wal_id: u64,
    /// Highest sequence number persisted to WAL or SSTables.
    pub last_sequence: u64,
    /// Live SSTables grouped by level (`levels[0]` = L0, `levels[1]` = L1, ...).
    pub levels: Vec<Vec<SstableMeta>>,
}

impl Manifest {
    /// Creates an empty initial manifest with `num_levels` levels (minimum 2).
    #[must_use]
    pub fn new(num_levels: usize) -> Self {
        Self {
            version: MANIFEST_VERSION,
            next_file_id: 2,
            active_wal_id: 1,
            last_sequence: 0,
            levels: vec![Vec::new(); num_levels.max(2)],
        }
    }

    /// Canonical filename for a WAL segment ID.
    #[must_use]
    pub fn wal_file_name(wal_id: u64) -> String {
        format!("wal-{wal_id:08}.log")
    }

    /// Allocates a fresh monotonic file ID.
    pub fn alloc_file_id(&mut self) -> u64 {
        let id = self.next_file_id;
        self.next_file_id += 1;
        id
    }

    /// Loads `MANIFEST` from `backend` and verifies its magic and CRC32 checksum.
    pub fn load<B: StorageBackend>(backend: &B) -> Result<Self> {
        let file = backend.open_read(MANIFEST_FILE)?;
        let raw = file.read_all()?;
        if raw.len() < 8 {
            return Err(StorageError::Corruption {
                context: "manifest",
                detail: "manifest file too short".to_string(),
            });
        }
        let payload_len = raw.len() - 8;
        let payload = &raw[..payload_len];
        let expected_crc = u32::from_le_bytes(
            raw[payload_len..payload_len + 4]
                .try_into()
                .expect("4 bytes"),
        );
        let magic = &raw[payload_len + 4..];
        if magic != MANIFEST_MAGIC {
            return Err(StorageError::Corruption {
                context: "manifest",
                detail: "invalid manifest magic".to_string(),
            });
        }
        let actual_crc = crc32fast::hash(payload);
        if actual_crc != expected_crc {
            return Err(StorageError::Corruption {
                context: "manifest",
                detail: format!(
                    "manifest CRC32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
                ),
            });
        }
        let manifest: Self =
            bincode::deserialize(payload).map_err(|e| StorageError::Codec(e.to_string()))?;
        if manifest.version != MANIFEST_VERSION {
            return Err(StorageError::Corruption {
                context: "manifest",
                detail: format!("unsupported manifest version {}", manifest.version),
            });
        }
        Ok(manifest)
    }

    /// Atomically persists the manifest via write-temp + fsync + atomic rename.
    pub fn store_atomic<B: StorageBackend>(&self, backend: &B) -> Result<()> {
        let payload = bincode::serialize(self).map_err(|e| StorageError::Codec(e.to_string()))?;
        let crc = crc32fast::hash(&payload);
        let mut out = BytesMut::with_capacity(payload.len() + 8);
        out.extend_from_slice(&payload);
        out.put_u32_le(crc);
        out.extend_from_slice(MANIFEST_MAGIC);

        backend.write_new(MANIFEST_TMP_FILE, &out, true)?;
        backend.rename(MANIFEST_TMP_FILE, MANIFEST_FILE)?;
        backend.sync_dir()?;
        Ok(())
    }
}
