//! Deterministic in-memory fault-injecting disk implementing [`StorageBackend`].
//!
//! Models separate *staged* (page cache) and *durable* (fsynced) file state so
//! simulated crashes (`kill -9` / power loss) drop un-fsynced writes or leave
//! torn tails, and optional fault probabilities inject I/O errors or torn writes.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use il_storage::{Result as StorageResult, StorageBackend, StorageError, StorageFile};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

/// Fault-injection parameters for [`SimDisk`].
#[derive(Debug, Clone)]
pub struct DiskFaultConfig {
    /// Probability `[0.0, 1.0]` that an `append` or `write_new` fails with an I/O error.
    pub write_error_prob: f64,
    /// Probability `[0.0, 1.0]` that an `append` writes only a partial torn prefix before failing.
    pub torn_write_prob: f64,
    /// Probability `[0.0, 1.0]` that `sync` fails (simulating mid-fsync I/O failure).
    pub sync_error_prob: f64,
    /// Probability `[0.0, 1.0]` that a simulated crash preserves a torn prefix of un-fsynced tail data.
    pub crash_torn_tail_prob: f64,
}

impl Default for DiskFaultConfig {
    fn default() -> Self {
        Self {
            write_error_prob: 0.0,
            torn_write_prob: 0.0,
            sync_error_prob: 0.0,
            crash_torn_tail_prob: 0.5,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct FileEntry {
    durable: Vec<u8>,
    staged: Vec<u8>,
}

#[derive(Debug)]
struct DiskInner {
    /// Committed directory entries (visible after `sync_dir` or crash recovery).
    durable_files: BTreeMap<String, FileEntry>,
    /// Current working directory entries (including un-synced renames/creates/deletes).
    live_files: BTreeMap<String, FileEntry>,
    faults: DiskFaultConfig,
    rng: SmallRng,
    faults_enabled: bool,
}

/// Deterministic fault-injecting in-memory storage backend.
#[derive(Debug, Clone)]
pub struct SimDisk {
    inner: Arc<Mutex<DiskInner>>,
}

impl SimDisk {
    /// Creates a new empty [`SimDisk`] with `seed` and `faults`.
    #[must_use]
    pub fn new(seed: u64, faults: DiskFaultConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(DiskInner {
                durable_files: BTreeMap::new(),
                live_files: BTreeMap::new(),
                faults,
                rng: SmallRng::seed_from_u64(seed),
                faults_enabled: true,
            })),
        }
    }

    /// Enables or disables probabilistic disk faults (e.g., disabled during recovery checks).
    pub fn set_faults_enabled(&self, enabled: bool) {
        if let Ok(mut g) = self.inner.lock() {
            g.faults_enabled = enabled;
        }
    }

    /// Simulates a sudden crash / power loss (`kill -9`):
    /// - Reverts un-synced directory metadata (`rename`, `remove`, un-synced creates).
    /// - Drops un-fsynced staged writes (or keeps a random torn tail prefix).
    pub fn crash(&self) {
        let mut g = self.inner.lock().expect("sim disk lock");
        let mut recovered = BTreeMap::new();
        let crash_torn_prob = g.faults.crash_torn_tail_prob;

        let durable_entries: Vec<(String, FileEntry)> = g
            .durable_files
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        for (name, mut entry) in durable_entries {
            // Check if live file had un-synced staged tail.
            let extra_tail = g
                .live_files
                .get(&name)
                .filter(|live| live.staged.len() > entry.durable.len())
                .map(|live| live.staged[entry.durable.len()..].to_vec());
            if let Some(tail) = extra_tail {
                if g.rng.gen_bool(crash_torn_prob) {
                    let keep = g.rng.gen_range(1..=tail.len());
                    entry.durable.extend_from_slice(&tail[..keep]);
                }
            }
            entry.staged.clone_from(&entry.durable);
            recovered.insert(name, entry);
        }

        g.durable_files = recovered.clone();
        g.live_files = recovered;
    }

    /// Flips 1 bit at `offset` in `name` to simulate silent media corruption (SM-3).
    #[must_use]
    pub fn inject_bit_flip(&self, name: &str, offset: usize) -> bool {
        let mut g = self.inner.lock().expect("sim disk lock");
        let mut flipped = false;
        if let Some(f) = g.live_files.get_mut(name) {
            if offset < f.staged.len() {
                f.staged[offset] ^= 0x01;
                flipped = true;
            }
        }
        if let Some(f) = g.durable_files.get_mut(name) {
            if offset < f.durable.len() {
                f.durable[offset] ^= 0x01;
            }
        }
        flipped
    }
}

/// Handle to an open file on [`SimDisk`].
#[derive(Debug, Clone)]
pub struct SimFile {
    name: String,
    inner: Arc<Mutex<DiskInner>>,
}

impl StorageFile for SimFile {
    fn len(&self) -> StorageResult<u64> {
        let g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "len",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        let f = g
            .live_files
            .get(&self.name)
            .ok_or_else(|| StorageError::NotFound(self.name.clone()))?;
        Ok(f.staged.len() as u64)
    }

    fn read_at(&self, offset: u64, len: usize) -> StorageResult<Bytes> {
        let g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "read_at",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        let f = g
            .live_files
            .get(&self.name)
            .ok_or_else(|| StorageError::NotFound(self.name.clone()))?;
        let start = usize::try_from(offset).map_err(|_| StorageError::Io {
            op: "read_at",
            message: "offset overflow".to_string(),
        })?;
        let end = start.checked_add(len).ok_or_else(|| StorageError::Io {
            op: "read_at",
            message: "length overflow".to_string(),
        })?;
        if end > f.staged.len() {
            return Err(StorageError::Io {
                op: "read_at",
                message: format!(
                    "unexpected EOF on {}: requested {start}..{end}, len {}",
                    self.name,
                    f.staged.len()
                ),
            });
        }
        Ok(Bytes::copy_from_slice(&f.staged[start..end]))
    }

    fn append(&mut self, data: &[u8]) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "append",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        if g.faults_enabled && g.faults.write_error_prob > 0.0 {
            let p = g.faults.write_error_prob;
            if g.rng.gen_bool(p) {
                return Err(StorageError::Io {
                    op: "append",
                    message: "simulated disk write failure".to_string(),
                });
            }
        }
        if g.faults_enabled && g.faults.torn_write_prob > 0.0 && data.len() > 1 {
            let p = g.faults.torn_write_prob;
            if g.rng.gen_bool(p) {
                let partial = g.rng.gen_range(1..data.len());
                let f = g
                    .live_files
                    .get_mut(&self.name)
                    .ok_or_else(|| StorageError::NotFound(self.name.clone()))?;
                f.staged.extend_from_slice(&data[..partial]);
                return Err(StorageError::Io {
                    op: "append",
                    message: "simulated torn write".to_string(),
                });
            }
        }

        let f = g
            .live_files
            .get_mut(&self.name)
            .ok_or_else(|| StorageError::NotFound(self.name.clone()))?;
        f.staged.extend_from_slice(data);
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "truncate",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        let new_len = usize::try_from(len).map_err(|_| StorageError::Io {
            op: "truncate",
            message: "truncate length overflow".to_string(),
        })?;
        if let Some(f) = g.live_files.get_mut(&self.name) {
            f.staged.truncate(new_len);
            f.durable.truncate(new_len);
        }
        if let Some(f) = g.durable_files.get_mut(&self.name) {
            f.staged.truncate(new_len);
            f.durable.truncate(new_len);
        }
        Ok(())
    }

    fn sync(&mut self) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "sync",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        if g.faults_enabled && g.faults.sync_error_prob > 0.0 {
            let p = g.faults.sync_error_prob;
            if g.rng.gen_bool(p) {
                return Err(StorageError::Io {
                    op: "sync",
                    message: "simulated fsync failure".to_string(),
                });
            }
        }
        let staged_copy = {
            let f = g
                .live_files
                .get_mut(&self.name)
                .ok_or_else(|| StorageError::NotFound(self.name.clone()))?;
            f.durable = f.staged.clone();
            f.durable.clone()
        };
        g.durable_files
            .entry(self.name.clone())
            .and_modify(|e| {
                e.durable.clone_from(&staged_copy);
                e.staged.clone_from(&staged_copy);
            })
            .or_insert_with(|| FileEntry {
                durable: staged_copy.clone(),
                staged: staged_copy,
            });
        Ok(())
    }
}

impl StorageBackend for SimDisk {
    type File = SimFile;

    fn open_read(&self, name: &str) -> StorageResult<Self::File> {
        let g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "open_read",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        if !g.live_files.contains_key(name) {
            return Err(StorageError::NotFound(name.to_string()));
        }
        Ok(SimFile {
            name: name.to_string(),
            inner: Arc::clone(&self.inner),
        })
    }

    fn create_or_append(&self, name: &str) -> StorageResult<Self::File> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "create_or_append",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        g.live_files.entry(name.to_string()).or_default();
        Ok(SimFile {
            name: name.to_string(),
            inner: Arc::clone(&self.inner),
        })
    }

    fn write_new(&self, name: &str, data: &[u8], sync: bool) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "write_new",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        if g.faults_enabled && g.faults.write_error_prob > 0.0 {
            let p = g.faults.write_error_prob;
            if g.rng.gen_bool(p) {
                return Err(StorageError::Io {
                    op: "write_new",
                    message: "simulated disk write_new failure".to_string(),
                });
            }
        }
        let mut entry = FileEntry {
            durable: Vec::new(),
            staged: data.to_vec(),
        };
        if sync {
            if g.faults_enabled && g.faults.sync_error_prob > 0.0 {
                let p = g.faults.sync_error_prob;
                if g.rng.gen_bool(p) {
                    g.live_files.insert(name.to_string(), entry);
                    return Err(StorageError::Io {
                        op: "write_new_sync",
                        message: "simulated fsync failure".to_string(),
                    });
                }
            }
            entry.durable = data.to_vec();
            g.durable_files.insert(name.to_string(), entry.clone());
        }
        g.live_files.insert(name.to_string(), entry);
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "rename",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        let entry = g
            .live_files
            .remove(from)
            .ok_or_else(|| StorageError::NotFound(from.to_string()))?;
        g.live_files.insert(to.to_string(), entry);
        Ok(())
    }

    fn remove(&self, name: &str) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "remove",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        g.live_files.remove(name);
        Ok(())
    }

    fn exists(&self, name: &str) -> StorageResult<bool> {
        let g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "exists",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        Ok(g.live_files.contains_key(name))
    }

    fn list_files(&self) -> StorageResult<Vec<String>> {
        let g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "list_files",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        Ok(g.live_files.keys().cloned().collect())
    }

    fn sync_dir(&self) -> StorageResult<()> {
        let mut g = self.inner.lock().map_err(|_| StorageError::Io {
            op: "sync_dir",
            message: "sim disk mutex poisoned".to_string(),
        })?;
        // Promote live directory entries (for synced files) into durable_files.
        let mut next_durable = BTreeMap::new();
        for (name, live) in &g.live_files {
            next_durable.insert(
                name.clone(),
                FileEntry {
                    durable: live.durable.clone(),
                    staged: live.staged.clone(),
                },
            );
        }
        g.durable_files = next_durable;
        Ok(())
    }
}
