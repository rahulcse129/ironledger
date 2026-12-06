//! Core LSM-tree storage engine coordinating WAL, MemTable, SSTables,
//! BlockCache, Manifest, Leveled Compaction, and crash recovery.

use std::ops::ControlFlow;
use std::sync::Arc;

use bytes::Bytes;
use tracing::{debug, info};

use crate::cache::BlockCache;
use crate::error::Result;
use crate::fs::{StorageBackend, StorageFile};
use crate::manifest::{Manifest, MANIFEST_FILE, MANIFEST_TMP_FILE};
use crate::memtable::{MemTable, ValueEntry};
use crate::merge::{EntrySource, MergeIterator, VecSource};
use crate::sstable::{write_sstable, SstableBuildOptions, SstableIter, SstableMeta, SstableReader};
use crate::wal::{replay_wal, FsyncPolicy, WalOpKind, WalRecord, WalWriter};

/// A write operation submitted to [`LsmEngine::write_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
    /// Insert or update `key` with `value`.
    Put {
        /// Key bytes.
        key: Bytes,
        /// Value bytes.
        value: Bytes,
    },
    /// Delete `key` (writes a tombstone).
    Delete {
        /// Key bytes.
        key: Bytes,
    },
}

/// Configuration parameters for [`LsmEngine`].
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Approximate MemTable size in bytes before flushing to an L0 SSTable.
    pub memtable_flush_bytes: usize,
    /// Number of L0 SSTables that triggers L0 -> L1 leveled compaction.
    pub l0_compaction_trigger: usize,
    /// Target byte size of Level 1; each deeper level scales by `level_size_multiplier`.
    pub l1_max_bytes: u64,
    /// Fanout multiplier between consecutive compacted levels (typically 10).
    pub level_size_multiplier: u64,
    /// Total number of LSM levels (L0 .. L{n-1}).
    pub num_levels: usize,
    /// Target uncompressed size per SSTable produced during compaction.
    pub target_sstable_bytes: usize,
    /// Data block target size in bytes.
    pub block_size: usize,
    /// Bloom filter bits per key.
    pub bloom_bits_per_key: usize,
    /// LRU block cache capacity in bytes (`0` disables block caching).
    pub block_cache_bytes: usize,
    /// WAL durability policy.
    pub fsync_policy: FsyncPolicy,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            memtable_flush_bytes: 4 * 1024 * 1024, // 4 MiB
            l0_compaction_trigger: 4,
            l1_max_bytes: 16 * 1024 * 1024, // 16 MiB
            level_size_multiplier: 10,
            num_levels: 5,
            target_sstable_bytes: 2 * 1024 * 1024, // 2 MiB
            block_size: 4096,
            bloom_bits_per_key: 10,
            block_cache_bytes: 16 * 1024 * 1024, // 16 MiB
            fsync_policy: FsyncPolicy::EveryWrite,
        }
    }
}

/// Runtime telemetry snapshot of the storage engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageStats {
    /// Current active MemTable approximate byte size.
    pub memtable_bytes: usize,
    /// Number of keys currently in the active MemTable.
    pub memtable_entries: usize,
    /// Highest committed write sequence number.
    pub last_sequence: u64,
    /// Number of SSTables per level.
    pub level_table_counts: Vec<usize>,
    /// Total bytes across SSTables per level.
    pub level_bytes: Vec<u64>,
    /// Total compactions completed since open.
    pub compactions_completed: u64,
    /// Block cache `(hits, misses, used_bytes)`.
    pub block_cache_stats: (u64, u64, usize),
}

struct SstableSource<'a, F: crate::fs::StorageFile>(SstableIter<'a, F>);

impl<F: crate::fs::StorageFile> EntrySource for SstableSource<'_, F> {
    fn next_item(&mut self) -> Result<Option<(Bytes, ValueEntry)>> {
        self.0.next_entry()
    }
}

/// Crash-safe, leveled LSM-tree storage engine parameterized by [`StorageBackend`].
pub struct LsmEngine<B: StorageBackend> {
    backend: B,
    config: LsmConfig,
    manifest: Manifest,
    memtable: MemTable,
    wal: WalWriter<B::File>,
    block_cache: Arc<BlockCache>,
    readers: Vec<Vec<SstableReader<B::File>>>,
    compactions_completed: u64,
}

impl<B: StorageBackend> LsmEngine<B> {
    /// Opens or recovers an LSM storage engine on `backend`.
    ///
    /// Recovery steps:
    /// 1. Clean up orphaned `.tmp` files from interrupted atomic renames.
    /// 2. Load and verify `MANIFEST` (or initialize a fresh one).
    /// 3. Open all live SSTables and verify their footers, Bloom filters, and index checksums.
    /// 4. Replay the active WAL, discarding any torn tail records and rebuilding the MemTable.
    pub fn open(backend: B, config: LsmConfig) -> Result<Self> {
        // 1. Clean up stale temporary files left by crashes before atomic rename.
        for name in backend.list_files()? {
            if name == MANIFEST_TMP_FILE
                || std::path::Path::new(&name)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("tmp"))
            {
                let _ = backend.remove(&name);
            }
        }

        // 2. Load or create Manifest.
        let mut manifest = if backend.exists(MANIFEST_FILE)? {
            Manifest::load(&backend)?
        } else {
            let m = Manifest::new(config.num_levels);
            m.store_atomic(&backend)?;
            m
        };
        if manifest.levels.len() < config.num_levels {
            manifest.levels.resize_with(config.num_levels, Vec::new);
        }

        let block_cache = Arc::new(BlockCache::new(config.block_cache_bytes));

        // 3. Open all live SSTables referenced by Manifest.
        let mut readers = Vec::with_capacity(manifest.levels.len());
        for level_metas in &manifest.levels {
            let mut level_readers = Vec::with_capacity(level_metas.len());
            for meta in level_metas {
                let file = backend.open_read(&SstableMeta::file_name(meta.id))?;
                let reader =
                    SstableReader::open(meta.clone(), file, Some(Arc::clone(&block_cache)))?;
                level_readers.push(reader);
            }
            readers.push(level_readers);
        }

        // 4. Replay active WAL if it exists, truncating any torn tail bytes before appending.
        let wal_name = Manifest::wal_file_name(manifest.active_wal_id);
        let mut memtable = MemTable::new();
        let mut valid_wal_bytes: Option<u64> = None;
        if backend.exists(&wal_name)? {
            let (records, report) = replay_wal(&backend, &wal_name)?;
            info!(
                wal = %wal_name,
                valid_records = report.valid_records,
                discarded_tail_bytes = report.discarded_tail_bytes,
                "recovered WAL"
            );
            if report.discarded_tail_bytes > 0 {
                valid_wal_bytes = Some(report.valid_bytes);
            }
            for rec in records {
                manifest.last_sequence = manifest.last_sequence.max(rec.seq);
                match rec.kind {
                    WalOpKind::Put => memtable.put(rec.key, rec.value, rec.seq),
                    WalOpKind::Delete => memtable.delete(rec.key, rec.seq),
                }
            }
        }

        let mut wal_file = backend.create_or_append(&wal_name)?;
        if let Some(valid_len) = valid_wal_bytes {
            wal_file.truncate(valid_len)?;
            wal_file.sync()?;
        }
        let wal = WalWriter::new(wal_file, config.fsync_policy)?;

        Ok(Self {
            backend,
            config,
            manifest,
            memtable,
            wal,
            block_cache,
            readers,
            compactions_completed: 0,
        })
    }

    /// Inserts or updates a key-value pair.
    pub fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<()> {
        self.write_batch(&[WriteOp::Put {
            key: key.into(),
            value: value.into(),
        }])
    }

    /// Deletes a key by writing a tombstone.
    pub fn delete(&mut self, key: impl Into<Bytes>) -> Result<()> {
        self.write_batch(&[WriteOp::Delete { key: key.into() }])
    }

    /// Atomically appends a batch of [`WriteOp`]s to the WAL and updates the MemTable,
    /// flushing and compacting if thresholds are crossed.
    pub fn write_batch(&mut self, ops: &[WriteOp]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut wal_records = Vec::with_capacity(ops.len());
        let mut next_seq = self.manifest.last_sequence;
        for op in ops {
            next_seq += 1;
            match op {
                WriteOp::Put { key, value } => wal_records.push(WalRecord {
                    seq: next_seq,
                    kind: WalOpKind::Put,
                    key: key.clone(),
                    value: value.clone(),
                }),
                WriteOp::Delete { key } => wal_records.push(WalRecord {
                    seq: next_seq,
                    kind: WalOpKind::Delete,
                    key: key.clone(),
                    value: Bytes::new(),
                }),
            }
        }

        // Write WAL first; only mutate in-memory state after WAL write succeeds.
        self.wal.append_batch(&wal_records)?;
        self.manifest.last_sequence = next_seq;
        for rec in wal_records {
            match rec.kind {
                WalOpKind::Put => self.memtable.put(rec.key, rec.value, rec.seq),
                WalOpKind::Delete => self.memtable.delete(rec.key, rec.seq),
            }
        }

        if self.memtable.approx_bytes() >= self.config.memtable_flush_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Forces an `fsync` on the active WAL segment.
    pub fn sync(&mut self) -> Result<()> {
        self.wal.sync()
    }

    /// Point lookup for `key`. Returns `None` if missing or deleted.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if let Some(entry) = self.memtable.get(key) {
            return Ok(entry.value().cloned());
        }

        // L0 tables may overlap; scan from newest (end) to oldest (front).
        for reader in self.readers[0].iter().rev() {
            if let Some(entry) = reader.get(key)? {
                return Ok(entry.value().cloned());
            }
        }

        // L1+ tables have disjoint sorted key ranges.
        for level in &self.readers[1..] {
            let idx = level.partition_point(|r| r.meta().max_key.as_slice() < key);
            if let Some(reader) = level.get(idx) {
                if key >= reader.meta().min_key.as_slice() {
                    if let Some(entry) = reader.get(key)? {
                        return Ok(entry.value().cloned());
                    }
                }
            }
        }

        Ok(None)
    }

    /// Scans live `(key, value)` pairs in the half-open range `[start, end)` in
    /// ascending key order.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Bytes, Bytes)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        self.visit_range(Some(start), Some(end), |k, v| {
            out.push((k, v));
            ControlFlow::Continue(())
        })?;
        Ok(out)
    }

    /// Scans live `(key, value)` pairs starting with `prefix` in ascending order,
    /// returning at most `limit` items (or unlimited if `limit == 0`).
    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Result<Vec<(Bytes, Bytes)>> {
        let mut out = Vec::new();
        self.visit_range(Some(prefix), None, |k, v| {
            if !k.starts_with(prefix) {
                return ControlFlow::Break(());
            }
            out.push((k, v));
            if limit > 0 && out.len() >= limit {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })?;
        Ok(out)
    }

    fn visit_range<F>(&self, start: Option<&[u8]>, end: Option<&[u8]>, mut visitor: F) -> Result<()>
    where
        F: FnMut(Bytes, Bytes) -> ControlFlow<()>,
    {
        let mut sources: Vec<Box<dyn EntrySource + '_>> = Vec::new();

        let mem_items: Vec<(Bytes, ValueEntry)> = match (start, end) {
            (Some(s), Some(e)) => self
                .memtable
                .range(s, e)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            (Some(s), None) => self
                .memtable
                .range_from(s)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            _ => self
                .memtable
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        };
        if !mem_items.is_empty() {
            sources.push(Box::new(VecSource::new(mem_items)));
        }

        // L0: all tables that could overlap [start, end).
        for reader in self.readers[0].iter().rev() {
            if range_overlaps_meta(reader.meta(), start, end) {
                sources.push(Box::new(SstableSource(reader.iter_from(start)?)));
            }
        }

        // L1+: only overlapping tables.
        for level in &self.readers[1..] {
            for reader in level {
                if range_overlaps_meta(reader.meta(), start, end) {
                    sources.push(Box::new(SstableSource(reader.iter_from(start)?)));
                }
            }
        }

        let mut merge = MergeIterator::new(sources)?;
        while let Some((key, entry)) = merge.next_entry()? {
            if let Some(e) = end {
                if key.as_ref() >= e {
                    break;
                }
            }
            if let ValueEntry::Put { value, .. } = entry {
                if visitor(key, value).is_break() {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Flushes the current MemTable to a new Level-0 SSTable, rotates the WAL,
    /// atomically updates `MANIFEST`, and triggers compaction if thresholds are met.
    pub fn flush(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        let sst_id = self.manifest.alloc_file_id();
        let new_wal_id = self.manifest.alloc_file_id();
        let old_wal_id = self.manifest.active_wal_id;

        let items: Vec<(Bytes, ValueEntry)> = self
            .memtable
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        let meta = write_sstable(
            &self.backend,
            sst_id,
            0,
            items,
            SstableBuildOptions {
                block_size: self.config.block_size,
                bloom_bits_per_key: self.config.bloom_bits_per_key,
            },
        )?;

        let sst_file = self.backend.open_read(&SstableMeta::file_name(sst_id))?;
        let reader =
            SstableReader::open(meta.clone(), sst_file, Some(Arc::clone(&self.block_cache)))?;

        // Prepare new WAL before updating Manifest so crash recovery always finds it.
        let new_wal_name = Manifest::wal_file_name(new_wal_id);
        let mut new_wal_file = self.backend.create_or_append(&new_wal_name)?;
        new_wal_file.sync()?;
        self.backend.sync_dir()?;

        // Commit new SSTable + rotated WAL atomically via Manifest.
        self.manifest.levels[0].push(meta);
        self.manifest.active_wal_id = new_wal_id;
        self.manifest.store_atomic(&self.backend)?;

        self.readers[0].push(reader);
        self.memtable = MemTable::new();
        self.wal = WalWriter::new(new_wal_file, self.config.fsync_policy)?;

        // Safe to delete old WAL now that Manifest durably references the SSTable.
        let old_wal_name = Manifest::wal_file_name(old_wal_id);
        let _ = self.backend.remove(&old_wal_name);

        debug!(sst_id, new_wal_id, "flushed memtable to L0 SSTable");
        self.maybe_compact()?;
        Ok(())
    }

    /// Runs leveled compaction steps until all levels are within configured limits.
    pub fn maybe_compact(&mut self) -> Result<()> {
        // L0 -> L1 while L0 count >= trigger.
        while self.readers[0].len() >= self.config.l0_compaction_trigger {
            self.compact_l0_to_l1()?;
        }

        // L1+ -> L(n+1) while level total bytes > budget.
        let mut level = 1;
        while level + 1 < self.readers.len() {
            let level_bytes: u64 = self.readers[level].iter().map(|r| r.meta().file_size).sum();
            let exponent = u32::try_from(level - 1).unwrap_or(10);
            let budget = self
                .config
                .l1_max_bytes
                .saturating_mul(self.config.level_size_multiplier.saturating_pow(exponent));
            if level_bytes > budget && !self.readers[level].is_empty() {
                self.compact_level(level)?;
            } else {
                level += 1;
            }
        }
        Ok(())
    }

    fn compact_l0_to_l1(&mut self) -> Result<()> {
        if self.readers[0].is_empty() {
            return Ok(());
        }
        let l0_indices: Vec<usize> = (0..self.readers[0].len()).collect();
        let (min_key, max_key) = key_bounds(&self.readers[0], &l0_indices);
        let l1_indices = overlapping_indices(&self.readers[1], &min_key, &max_key);
        self.execute_compaction(0, &l0_indices, 1, &l1_indices)
    }

    fn compact_level(&mut self, src_level: usize) -> Result<()> {
        if self.readers[src_level].is_empty() || src_level + 1 >= self.readers.len() {
            return Ok(());
        }
        // Pick the largest SSTable at src_level.
        let pick_idx = self.readers[src_level]
            .iter()
            .enumerate()
            .max_by_key(|(_, r)| r.meta().file_size)
            .map_or(0, |(idx, _)| idx);

        let src_indices = vec![pick_idx];
        let min_key = self.readers[src_level][pick_idx].meta().min_key.clone();
        let max_key = self.readers[src_level][pick_idx].meta().max_key.clone();
        let dst_indices = overlapping_indices(&self.readers[src_level + 1], &min_key, &max_key);

        self.execute_compaction(src_level, &src_indices, src_level + 1, &dst_indices)
    }

    fn execute_compaction(
        &mut self,
        src_level: usize,
        src_indices: &[usize],
        dst_level: usize,
        dst_indices: &[usize],
    ) -> Result<()> {
        // Compute merged key range to decide whether tombstones can be safely dropped.
        let mut range_min: Option<Vec<u8>> = None;
        let mut range_max: Option<Vec<u8>> = None;
        for &i in src_indices {
            update_bounds(
                self.readers[src_level][i].meta(),
                &mut range_min,
                &mut range_max,
            );
        }
        for &i in dst_indices {
            update_bounds(
                self.readers[dst_level][i].meta(),
                &mut range_min,
                &mut range_max,
            );
        }

        let (Some(rmin), Some(rmax)) = (range_min, range_max) else {
            return Ok(());
        };

        let drop_tombstones = !self.has_overlap_deeper_than(dst_level, &rmin, &rmax);

        // Merge all input SSTables.
        let merged_entries = {
            let mut sources: Vec<Box<dyn EntrySource + '_>> =
                Vec::with_capacity(src_indices.len() + dst_indices.len());
            for &i in src_indices {
                sources.push(Box::new(SstableSource(
                    self.readers[src_level][i].iter_from(None)?,
                )));
            }
            for &i in dst_indices {
                sources.push(Box::new(SstableSource(
                    self.readers[dst_level][i].iter_from(None)?,
                )));
            }

            let mut merge = MergeIterator::new(sources)?;
            let mut entries = Vec::new();
            while let Some((key, entry)) = merge.next_entry()? {
                if drop_tombstones && entry.is_tombstone() {
                    continue;
                }
                entries.push((key, entry));
            }
            entries
        };

        // Partition output into non-overlapping SSTables of ~target_sstable_bytes.
        let mut new_metas = Vec::new();
        let mut new_readers = Vec::new();
        let mut chunk: Vec<(Bytes, ValueEntry)> = Vec::new();
        let mut chunk_bytes = 0usize;

        let build_opts = SstableBuildOptions {
            block_size: self.config.block_size,
            bloom_bits_per_key: self.config.bloom_bits_per_key,
        };

        for (k, e) in merged_entries {
            let entry_bytes = k.len() + e.value().map_or(0, Bytes::len) + 17;
            chunk_bytes += entry_bytes;
            chunk.push((k, e));

            if chunk_bytes >= self.config.target_sstable_bytes {
                let id = self.manifest.alloc_file_id();
                let meta = write_sstable(
                    &self.backend,
                    id,
                    dst_level,
                    std::mem::take(&mut chunk),
                    build_opts,
                )?;
                let file = self.backend.open_read(&SstableMeta::file_name(id))?;
                let reader =
                    SstableReader::open(meta.clone(), file, Some(Arc::clone(&self.block_cache)))?;
                new_metas.push(meta);
                new_readers.push(reader);
                chunk_bytes = 0;
            }
        }

        if !chunk.is_empty() {
            let id = self.manifest.alloc_file_id();
            let meta = write_sstable(&self.backend, id, dst_level, chunk, build_opts)?;
            let file = self.backend.open_read(&SstableMeta::file_name(id))?;
            let reader =
                SstableReader::open(meta.clone(), file, Some(Arc::clone(&self.block_cache)))?;
            new_metas.push(meta);
            new_readers.push(reader);
        }

        // Collect retired SSTable IDs for cache eviction and file deletion.
        let mut retired_ids = Vec::with_capacity(src_indices.len() + dst_indices.len());
        for &i in src_indices {
            retired_ids.push(self.readers[src_level][i].meta().id);
        }
        for &i in dst_indices {
            retired_ids.push(self.readers[dst_level][i].meta().id);
        }

        // Update Manifest metadata (remove compacted inputs, insert new sorted tables at dst_level).
        let mut next_manifest = self.manifest.clone();
        remove_indices(&mut next_manifest.levels[src_level], src_indices);
        remove_indices(&mut next_manifest.levels[dst_level], dst_indices);
        next_manifest.levels[dst_level].extend(new_metas);
        next_manifest.levels[dst_level].sort_by(|a, b| a.min_key.cmp(&b.min_key));

        next_manifest.store_atomic(&self.backend)?;
        self.manifest = next_manifest;

        // Apply the same transition to in-memory readers.
        remove_indices(&mut self.readers[src_level], src_indices);
        remove_indices(&mut self.readers[dst_level], dst_indices);
        self.readers[dst_level].extend(new_readers);
        self.readers[dst_level].sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));

        // Evict cache and delete retired SSTable files.
        for id in retired_ids {
            self.block_cache.evict_table(id);
            let _ = self.backend.remove(&SstableMeta::file_name(id));
        }

        self.compactions_completed += 1;
        debug!(
            src_level,
            dst_level,
            compactions = self.compactions_completed,
            "completed leveled compaction"
        );
        Ok(())
    }

    fn has_overlap_deeper_than(&self, level: usize, min_key: &[u8], max_key: &[u8]) -> bool {
        for deeper in &self.readers[level + 1..] {
            for reader in deeper {
                if reader.meta().overlaps_range(min_key, max_key) {
                    return true;
                }
            }
        }
        false
    }

    /// Returns telemetry metrics for this storage engine instance.
    #[must_use]
    pub fn stats(&self) -> StorageStats {
        let level_table_counts = self.readers.iter().map(Vec::len).collect();
        let level_bytes = self
            .readers
            .iter()
            .map(|lvl| lvl.iter().map(|r| r.meta().file_size).sum())
            .collect();
        StorageStats {
            memtable_bytes: self.memtable.approx_bytes(),
            memtable_entries: self.memtable.len(),
            last_sequence: self.manifest.last_sequence,
            level_table_counts,
            level_bytes,
            compactions_completed: self.compactions_completed,
            block_cache_stats: self.block_cache.stats(),
        }
    }
}

fn range_overlaps_meta(meta: &SstableMeta, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
    if let Some(s) = start {
        if meta.max_key.as_slice() < s {
            return false;
        }
    }
    if let Some(e) = end {
        if meta.min_key.as_slice() >= e {
            return false;
        }
    }
    true
}

fn key_bounds<F: crate::fs::StorageFile>(
    readers: &[SstableReader<F>],
    indices: &[usize],
) -> (Vec<u8>, Vec<u8>) {
    let mut min_k: Option<Vec<u8>> = None;
    let mut max_k: Option<Vec<u8>> = None;
    for &i in indices {
        update_bounds(readers[i].meta(), &mut min_k, &mut max_k);
    }
    (min_k.unwrap_or_default(), max_k.unwrap_or_default())
}

fn update_bounds(meta: &SstableMeta, min_k: &mut Option<Vec<u8>>, max_k: &mut Option<Vec<u8>>) {
    match min_k {
        Some(cur) if meta.min_key.as_slice() < cur.as_slice() => cur.clone_from(&meta.min_key),
        None => *min_k = Some(meta.min_key.clone()),
        _ => {}
    }
    match max_k {
        Some(cur) if meta.max_key.as_slice() > cur.as_slice() => cur.clone_from(&meta.max_key),
        None => *max_k = Some(meta.max_key.clone()),
        _ => {}
    }
}

fn overlapping_indices<F: crate::fs::StorageFile>(
    readers: &[SstableReader<F>],
    min_key: &[u8],
    max_key: &[u8],
) -> Vec<usize> {
    readers
        .iter()
        .enumerate()
        .filter(|(_, r)| r.meta().overlaps_range(min_key, max_key))
        .map(|(i, _)| i)
        .collect()
}

fn remove_indices<T>(vec: &mut Vec<T>, indices: &[usize]) {
    let mut sorted = indices.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    for idx in sorted.into_iter().rev() {
        vec.remove(idx);
    }
}
