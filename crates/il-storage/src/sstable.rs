//! Immutable Sorted String Table (SSTable) writer, reader, and block-level
//! iterator.
//!
//! File layout:
//! ```text
//! [Data Block 0 + CRC32]
//! [Data Block 1 + CRC32]
//! ...
//! [Bloom Filter Block + CRC32]
//! [Index Block + CRC32]
//! [Footer (48 bytes): index_handle, bloom_handle, entry_count, max_seq, crc32, magic "ILST"]
//! ```

use std::cmp::Ordering;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};

use crate::bloom::BloomFilter;
use crate::cache::{BlockCache, BlockCacheKey};
use crate::error::{Result, StorageError};
use crate::fs::{StorageBackend, StorageFile};
use crate::memtable::ValueEntry;

const FOOTER_LEN: usize = 48;
const FOOTER_MAGIC: &[u8; 4] = b"ILST";
const DEFAULT_BLOCK_SIZE: usize = 4096;
const DEFAULT_BLOOM_BITS_PER_KEY: usize = 10;

/// Byte range of a block (payload only; 4-byte CRC32 immediately follows).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    /// Start offset in the SSTable file.
    pub offset: u64,
    /// Payload length in bytes (excluding the 4-byte trailing CRC32).
    pub len: u32,
}

/// Index entry pointing to one data block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    /// First key in the data block.
    pub first_key: Bytes,
    /// Last key in the data block.
    pub last_key: Bytes,
    /// Location of the data block in the SSTable file.
    pub handle: BlockHandle,
}

/// Metadata summarizing a written SSTable, persisted in the Manifest.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SstableMeta {
    /// Unique numeric SSTable file identifier.
    pub id: u64,
    /// LSM level (`0` for flushed MemTables, `1..` for compacted levels).
    pub level: usize,
    /// File size in bytes.
    pub file_size: u64,
    /// Number of key/entry pairs stored.
    pub entry_count: u64,
    /// Smallest key in this SSTable.
    pub min_key: Vec<u8>,
    /// Largest key in this SSTable.
    pub max_key: Vec<u8>,
    /// Maximum sequence number present in this SSTable.
    pub max_seq: u64,
}

impl SstableMeta {
    /// Canonical filename for this SSTable ID.
    #[must_use]
    pub fn file_name(id: u64) -> String {
        format!("sst-{id:08}.sst")
    }

    /// Returns `true` if `[self.min_key, self.max_key]` overlaps `[start, end]`.
    #[must_use]
    pub fn overlaps_range(&self, start: &[u8], end: &[u8]) -> bool {
        self.max_key.as_slice() >= start && self.min_key.as_slice() <= end
    }
}

/// Configuration for building an SSTable.
#[derive(Debug, Clone, Copy)]
pub struct SstableBuildOptions {
    /// Target uncompressed payload size per data block.
    pub block_size: usize,
    /// Bits per key for the per-SSTable Bloom filter.
    pub bloom_bits_per_key: usize,
}

impl Default for SstableBuildOptions {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            bloom_bits_per_key: DEFAULT_BLOOM_BITS_PER_KEY,
        }
    }
}

/// Builds an SSTable from an iterator of sorted `(Bytes, ValueEntry)` pairs and
/// writes it atomically to `backend` with `fsync`.
pub fn write_sstable<B, I>(
    backend: &B,
    id: u64,
    level: usize,
    entries: I,
    opts: SstableBuildOptions,
) -> Result<SstableMeta>
where
    B: StorageBackend,
    I: IntoIterator<Item = (Bytes, ValueEntry)>,
{
    let mut file_buf = BytesMut::new();
    let mut block_buf = BytesMut::with_capacity(opts.block_size.max(256));
    let mut index_entries = Vec::new();
    let mut all_keys: Vec<Bytes> = Vec::new();

    let mut current_first_key: Option<Bytes> = None;
    let mut current_last_key: Option<Bytes> = None;
    let mut min_key: Option<Bytes> = None;
    let mut max_key: Option<Bytes> = None;
    let mut max_seq: u64 = 0;
    let mut entry_count: u64 = 0;

    for (key, entry) in entries {
        if let Some(prev_max) = &max_key {
            if key.as_ref() <= prev_max.as_ref() {
                return Err(StorageError::InvalidArgument(
                    "SSTable entries must be strictly sorted with unique keys".to_string(),
                ));
            }
        }
        if min_key.is_none() {
            min_key = Some(key.clone());
        }
        max_key = Some(key.clone());
        max_seq = max_seq.max(entry.seq());
        entry_count += 1;
        all_keys.push(key.clone());

        if current_first_key.is_none() {
            current_first_key = Some(key.clone());
        }
        current_last_key = Some(key.clone());

        encode_entry(&key, &entry, &mut block_buf)?;

        if block_buf.len() >= opts.block_size {
            flush_data_block(
                &mut file_buf,
                &mut block_buf,
                &mut index_entries,
                current_first_key.take().expect("first key set"),
                current_last_key.take().expect("last key set"),
            )?;
        }
    }

    if !block_buf.is_empty() {
        flush_data_block(
            &mut file_buf,
            &mut block_buf,
            &mut index_entries,
            current_first_key.take().expect("first key set"),
            current_last_key.take().expect("last key set"),
        )?;
    }

    if entry_count == 0 {
        return Err(StorageError::InvalidArgument(
            "cannot build empty SSTable".to_string(),
        ));
    }

    // Write Bloom filter block + CRC32.
    let key_refs: Vec<&[u8]> = all_keys.iter().map(Bytes::as_ref).collect();
    let bloom = BloomFilter::build(&key_refs, opts.bloom_bits_per_key);
    let bloom_bytes = bloom.encode();
    let bloom_offset = file_buf.len() as u64;
    let bloom_len = u32::try_from(bloom_bytes.len())
        .map_err(|_| StorageError::InvalidArgument("bloom block exceeds u32::MAX".to_string()))?;
    let bloom_crc = crc32fast::hash(&bloom_bytes);
    file_buf.extend_from_slice(&bloom_bytes);
    file_buf.put_u32_le(bloom_crc);

    // Write Index block + CRC32.
    let index_bytes = encode_index_block(&index_entries)?;
    let index_offset = file_buf.len() as u64;
    let index_len = u32::try_from(index_bytes.len())
        .map_err(|_| StorageError::InvalidArgument("index block exceeds u32::MAX".to_string()))?;
    let index_crc = crc32fast::hash(&index_bytes);
    file_buf.extend_from_slice(&index_bytes);
    file_buf.put_u32_le(index_crc);

    // Write 48-byte Footer.
    let mut footer_payload = BytesMut::with_capacity(40);
    footer_payload.put_u64_le(index_offset);
    footer_payload.put_u32_le(index_len);
    footer_payload.put_u64_le(bloom_offset);
    footer_payload.put_u32_le(bloom_len);
    footer_payload.put_u64_le(entry_count);
    footer_payload.put_u64_le(max_seq);
    let footer_crc = crc32fast::hash(&footer_payload);

    file_buf.extend_from_slice(&footer_payload);
    file_buf.put_u32_le(footer_crc);
    file_buf.extend_from_slice(FOOTER_MAGIC);

    let file_name = SstableMeta::file_name(id);
    let tmp_name = format!("{file_name}.tmp");
    backend.write_new(&tmp_name, &file_buf, true)?;
    backend.rename(&tmp_name, &file_name)?;
    backend.sync_dir()?;

    Ok(SstableMeta {
        id,
        level,
        file_size: file_buf.len() as u64,
        entry_count,
        min_key: min_key.expect("min key").to_vec(),
        max_key: max_key.expect("max key").to_vec(),
        max_seq,
    })
}

fn flush_data_block(
    file_buf: &mut BytesMut,
    block_buf: &mut BytesMut,
    index_entries: &mut Vec<IndexEntry>,
    first_key: Bytes,
    last_key: Bytes,
) -> Result<()> {
    let offset = file_buf.len() as u64;
    let len = u32::try_from(block_buf.len())
        .map_err(|_| StorageError::InvalidArgument("data block exceeds u32::MAX".to_string()))?;
    let crc = crc32fast::hash(block_buf);
    file_buf.extend_from_slice(block_buf);
    file_buf.put_u32_le(crc);
    block_buf.clear();

    index_entries.push(IndexEntry {
        first_key,
        last_key,
        handle: BlockHandle { offset, len },
    });
    Ok(())
}

fn encode_entry(key: &[u8], entry: &ValueEntry, buf: &mut BytesMut) -> Result<()> {
    let klen = u32::try_from(key.len())
        .map_err(|_| StorageError::InvalidArgument("key exceeds u32::MAX".to_string()))?;
    match entry {
        ValueEntry::Put { seq, value } => {
            let vlen = u32::try_from(value.len())
                .map_err(|_| StorageError::InvalidArgument("value exceeds u32::MAX".to_string()))?;
            buf.put_u8(0);
            buf.put_u64_le(*seq);
            buf.put_u32_le(klen);
            buf.put_u32_le(vlen);
            buf.extend_from_slice(key);
            buf.extend_from_slice(value);
        }
        ValueEntry::Delete { seq } => {
            buf.put_u8(1);
            buf.put_u64_le(*seq);
            buf.put_u32_le(klen);
            buf.put_u32_le(0);
            buf.extend_from_slice(key);
        }
    }
    Ok(())
}

fn decode_block_entries(block: &Bytes) -> Result<Vec<(Bytes, ValueEntry)>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    while pos < block.len() {
        if pos + 17 > block.len() {
            return Err(StorageError::Corruption {
                context: "sstable_block",
                detail: "truncated entry header in data block".to_string(),
            });
        }
        let kind = block[pos];
        let seq = u64::from_le_bytes(block[pos + 1..pos + 9].try_into().expect("8 bytes"));
        let klen =
            u32::from_le_bytes(block[pos + 9..pos + 13].try_into().expect("4 bytes")) as usize;
        let vlen =
            u32::from_le_bytes(block[pos + 13..pos + 17].try_into().expect("4 bytes")) as usize;
        pos += 17;

        let end = pos
            .checked_add(klen)
            .and_then(|x| x.checked_add(vlen))
            .ok_or_else(|| StorageError::Corruption {
                context: "sstable_block",
                detail: "entry length overflow".to_string(),
            })?;
        if end > block.len() {
            return Err(StorageError::Corruption {
                context: "sstable_block",
                detail: "truncated key/value in data block".to_string(),
            });
        }
        let key = block.slice(pos..pos + klen);
        let entry = match kind {
            0 => ValueEntry::Put {
                seq,
                value: block.slice(pos + klen..end),
            },
            1 => ValueEntry::Delete { seq },
            other => {
                return Err(StorageError::Corruption {
                    context: "sstable_block",
                    detail: format!("unknown entry kind {other}"),
                })
            }
        };
        entries.push((key, entry));
        pos = end;
    }
    Ok(entries)
}

fn encode_index_block(entries: &[IndexEntry]) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    let count = u32::try_from(entries.len())
        .map_err(|_| StorageError::InvalidArgument("too many index entries".to_string()))?;
    buf.put_u32_le(count);
    for e in entries {
        let flen = u32::try_from(e.first_key.len())
            .map_err(|_| StorageError::InvalidArgument("index key exceeds u32::MAX".to_string()))?;
        let llen = u32::try_from(e.last_key.len())
            .map_err(|_| StorageError::InvalidArgument("index key exceeds u32::MAX".to_string()))?;
        buf.put_u32_le(flen);
        buf.extend_from_slice(&e.first_key);
        buf.put_u32_le(llen);
        buf.extend_from_slice(&e.last_key);
        buf.put_u64_le(e.handle.offset);
        buf.put_u32_le(e.handle.len);
    }
    Ok(buf.freeze())
}

fn decode_index_block(data: &Bytes) -> Result<Vec<IndexEntry>> {
    if data.len() < 4 {
        return Err(StorageError::Corruption {
            context: "sstable_index",
            detail: "index block too short".to_string(),
        });
    }
    let count = u32::from_le_bytes(data[0..4].try_into().expect("4 bytes")) as usize;
    let mut pos = 4usize;
    let mut entries = Vec::with_capacity(count.min(65_536));
    for _ in 0..count {
        if pos + 4 > data.len() {
            return Err(StorageError::Corruption {
                context: "sstable_index",
                detail: "truncated first_key length".to_string(),
            });
        }
        let first_len =
            u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4 bytes")) as usize;
        pos += 4;
        if pos + first_len + 4 > data.len() {
            return Err(StorageError::Corruption {
                context: "sstable_index",
                detail: "truncated first_key".to_string(),
            });
        }
        let first_key = data.slice(pos..pos + first_len);
        pos += first_len;
        let last_len = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4 bytes")) as usize;
        pos += 4;
        if pos + last_len + 12 > data.len() {
            return Err(StorageError::Corruption {
                context: "sstable_index",
                detail: "truncated last_key or handle".to_string(),
            });
        }
        let last_key = data.slice(pos..pos + last_len);
        pos += last_len;
        let offset = u64::from_le_bytes(data[pos..pos + 8].try_into().expect("8 bytes"));
        let block_len = u32::from_le_bytes(data[pos + 8..pos + 12].try_into().expect("4 bytes"));
        pos += 12;
        entries.push(IndexEntry {
            first_key,
            last_key,
            handle: BlockHandle {
                offset,
                len: block_len,
            },
        });
    }
    if pos != data.len() {
        return Err(StorageError::Corruption {
            context: "sstable_index",
            detail: "trailing bytes in index block".to_string(),
        });
    }
    Ok(entries)
}

fn read_checked_block<F: StorageFile>(
    file: &F,
    handle: BlockHandle,
    context: &'static str,
) -> Result<Bytes> {
    let total_len = handle.len as usize + 4;
    let raw = file.read_at(handle.offset, total_len)?;
    if raw.len() != total_len {
        return Err(StorageError::Corruption {
            context,
            detail: "short read on block".to_string(),
        });
    }
    let payload = raw.slice(0..handle.len as usize);
    let expected_crc = u32::from_le_bytes(raw[handle.len as usize..].try_into().expect("4 bytes"));
    let actual_crc = crc32fast::hash(&payload);
    if actual_crc != expected_crc {
        return Err(StorageError::Corruption {
            context,
            detail: format!(
                "block CRC32 mismatch at offset {}: expected {expected_crc:#010x}, got {actual_crc:#010x}",
                handle.offset
            ),
        });
    }
    Ok(payload)
}

/// Immutable reader for an SSTable file, caching its index, Bloom filter, and
/// optionally data blocks via [`BlockCache`].
pub struct SstableReader<F: StorageFile> {
    meta: SstableMeta,
    file: F,
    index: Vec<IndexEntry>,
    bloom: BloomFilter,
    block_cache: Option<Arc<BlockCache>>,
}

impl<F: StorageFile> SstableReader<F> {
    /// Opens an SSTable, validates its footer, index, and Bloom filter checksums.
    pub fn open(meta: SstableMeta, file: F, block_cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let file_len = file.len()?;
        if file_len < FOOTER_LEN as u64 {
            return Err(StorageError::Corruption {
                context: "sstable_footer",
                detail: format!("SSTable {} smaller than footer ({file_len} bytes)", meta.id),
            });
        }
        let footer = file.read_at(file_len - FOOTER_LEN as u64, FOOTER_LEN)?;
        if &footer[44..48] != FOOTER_MAGIC {
            return Err(StorageError::Corruption {
                context: "sstable_footer",
                detail: "invalid SSTable footer magic".to_string(),
            });
        }
        let expected_fcrc = u32::from_le_bytes(footer[40..44].try_into().expect("4 bytes"));
        let actual_fcrc = crc32fast::hash(&footer[0..40]);
        if actual_fcrc != expected_fcrc {
            return Err(StorageError::Corruption {
                context: "sstable_footer",
                detail: "footer CRC32 mismatch".to_string(),
            });
        }

        let index_offset = u64::from_le_bytes(footer[0..8].try_into().expect("8 bytes"));
        let index_len = u32::from_le_bytes(footer[8..12].try_into().expect("4 bytes"));
        let bloom_offset = u64::from_le_bytes(footer[12..20].try_into().expect("8 bytes"));
        let bloom_len = u32::from_le_bytes(footer[20..24].try_into().expect("4 bytes"));

        let bloom_bytes = read_checked_block(
            &file,
            BlockHandle {
                offset: bloom_offset,
                len: bloom_len,
            },
            "sstable_bloom",
        )?;
        let bloom = BloomFilter::decode(&bloom_bytes)?;

        let index_bytes = read_checked_block(
            &file,
            BlockHandle {
                offset: index_offset,
                len: index_len,
            },
            "sstable_index",
        )?;
        let index = decode_index_block(&index_bytes)?;

        Ok(Self {
            meta,
            file,
            index,
            bloom,
            block_cache,
        })
    }

    /// Returns this SSTable's metadata.
    #[must_use]
    pub fn meta(&self) -> &SstableMeta {
        &self.meta
    }

    /// Point lookup for `key`. Uses min/max bounds and the Bloom filter before
    /// reading any data block.
    pub fn get(&self, key: &[u8]) -> Result<Option<ValueEntry>> {
        if key < self.meta.min_key.as_slice() || key > self.meta.max_key.as_slice() {
            return Ok(None);
        }
        if !self.bloom.may_contain(key) {
            return Ok(None);
        }

        // Binary search for the first block whose last_key >= key.
        let block_idx = self
            .index
            .partition_point(|idx| idx.last_key.as_ref() < key);
        if block_idx >= self.index.len() {
            return Ok(None);
        }
        if self.index[block_idx].first_key.as_ref() > key {
            return Ok(None);
        }

        let block_entries = self.read_block_entries(block_idx)?;
        match block_entries.binary_search_by(|(k, _)| k.as_ref().cmp(key)) {
            Ok(i) => Ok(Some(block_entries[i].1.clone())),
            Err(_) => Ok(None),
        }
    }

    /// Reads and decodes data block `block_idx`, consulting `block_cache` if configured.
    fn read_block_entries(&self, block_idx: usize) -> Result<Vec<(Bytes, ValueEntry)>> {
        let handle = self.index[block_idx].handle;
        let cache_key = BlockCacheKey {
            sstable_id: self.meta.id,
            offset: handle.offset,
        };
        if let Some(cache) = &self.block_cache {
            if let Some(cached) = cache.get(cache_key) {
                return decode_block_entries(&cached);
            }
        }
        let payload = read_checked_block(&self.file, handle, "sstable_block")?;
        if let Some(cache) = &self.block_cache {
            cache.insert(cache_key, payload.clone());
        }
        decode_block_entries(&payload)
    }

    /// Creates a forward iterator starting at the first key `>= start` (or the
    /// beginning of the table if `start` is `None`).
    pub fn iter_from(&self, start: Option<&[u8]>) -> Result<SstableIter<'_, F>> {
        let start_block = match start {
            None => 0,
            Some(k) => self.index.partition_point(|idx| idx.last_key.as_ref() < k),
        };
        let mut iter = SstableIter {
            reader: self,
            next_block: start_block,
            current_entries: Vec::new(),
            entry_pos: 0,
        };
        if let Some(k) = start {
            iter.seek(k)?;
        }
        Ok(iter)
    }
}

/// Forward streaming iterator over an [`SstableReader`].
pub struct SstableIter<'a, F: StorageFile> {
    reader: &'a SstableReader<F>,
    next_block: usize,
    current_entries: Vec<(Bytes, ValueEntry)>,
    entry_pos: usize,
}

impl<F: StorageFile> SstableIter<'_, F> {
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        if self.next_block >= self.reader.index.len() {
            return Ok(());
        }
        let entries = self.reader.read_block_entries(self.next_block)?;
        self.next_block += 1;
        let idx = entries.partition_point(|(k, _)| k.as_ref().cmp(target) == Ordering::Less);
        self.current_entries = entries;
        self.entry_pos = idx;
        Ok(())
    }

    /// Advances and returns the next `(Bytes, ValueEntry)` pair, or `None` at EOF.
    pub fn next_entry(&mut self) -> Result<Option<(Bytes, ValueEntry)>> {
        loop {
            if self.entry_pos < self.current_entries.len() {
                let item = self.current_entries[self.entry_pos].clone();
                self.entry_pos += 1;
                return Ok(Some(item));
            }
            if self.next_block >= self.reader.index.len() {
                return Ok(None);
            }
            self.current_entries = self.reader.read_block_entries(self.next_block)?;
            self.next_block += 1;
            self.entry_pos = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::LocalFsStorage;

    #[test]
    fn sstable_write_point_get_and_scan() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalFsStorage::open(dir.path()).unwrap();
        let cache = Arc::new(BlockCache::new(64 * 1024));

        let items: Vec<(Bytes, ValueEntry)> = (0..500u32)
            .map(|i| {
                let k = Bytes::from(format!("key:{i:05}"));
                let v = if i % 7 == 0 {
                    ValueEntry::Delete {
                        seq: u64::from(i) + 1,
                    }
                } else {
                    ValueEntry::Put {
                        seq: u64::from(i) + 1,
                        value: Bytes::from(format!("value-payload-{i:05}")),
                    }
                };
                (k, v)
            })
            .collect();

        let meta = write_sstable(
            &backend,
            1,
            0,
            items.clone(),
            SstableBuildOptions {
                block_size: 256,
                bloom_bits_per_key: 10,
            },
        )
        .unwrap();

        let file = backend.open_read(&SstableMeta::file_name(1)).unwrap();
        let reader = SstableReader::open(meta, file, Some(cache)).unwrap();

        for (k, expected) in &items {
            assert_eq!(reader.get(k).unwrap().as_ref(), Some(expected));
        }
        assert_eq!(reader.get(b"missing-key").unwrap(), None);

        let mut iter = reader.iter_from(Some(b"key:00250")).unwrap();
        let mut scanned = Vec::new();
        while let Some(item) = iter.next_entry().unwrap() {
            scanned.push(item);
        }
        assert_eq!(scanned, items[250..].to_vec());
    }
}
