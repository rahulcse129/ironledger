//! Safe, zero-`unsafe` bounded LRU block cache for SSTable data blocks.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use bytes::Bytes;

/// Cache key uniquely identifying a data block within an SSTable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockCacheKey {
    /// SSTable file ID.
    pub sstable_id: u64,
    /// Byte offset of the block within the SSTable file.
    pub offset: u64,
}

#[derive(Debug)]
struct CacheEntry {
    value: Bytes,
    access_seq: u64,
}

#[derive(Debug)]
struct CacheInner {
    capacity_bytes: usize,
    used_bytes: usize,
    next_seq: u64,
    entries: HashMap<BlockCacheKey, CacheEntry>,
    lru_queue: VecDeque<(BlockCacheKey, u64)>,
    hits: u64,
    misses: u64,
}

/// Thread-safe, bounded-memory LRU block cache (ST-8).
#[derive(Debug)]
pub struct BlockCache {
    inner: Mutex<CacheInner>,
}

impl BlockCache {
    /// Creates a block cache capped at `capacity_bytes`.
    /// Passing `0` disables caching.
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(CacheInner {
                capacity_bytes,
                used_bytes: 0,
                next_seq: 1,
                entries: HashMap::new(),
                lru_queue: VecDeque::new(),
                hits: 0,
                misses: 0,
            }),
        }
    }

    /// Retrieves a cached block by `(sstable_id, offset)` and updates its recency.
    #[must_use]
    pub fn get(&self, key: BlockCacheKey) -> Option<Bytes> {
        let mut inner = self.inner.lock().ok()?;
        if inner.capacity_bytes == 0 {
            return None;
        }
        let seq = inner.next_seq;
        inner.next_seq += 1;

        if let Some(entry) = inner.entries.get_mut(&key) {
            entry.access_seq = seq;
            let val = entry.value.clone();
            inner.lru_queue.push_back((key, seq));
            inner.hits += 1;
            Some(val)
        } else {
            inner.misses += 1;
            None
        }
    }

    /// Inserts a block into the cache, evicting least-recently-used blocks if
    /// needed to stay within `capacity_bytes`.
    pub fn insert(&self, key: BlockCacheKey, value: Bytes) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if inner.capacity_bytes == 0 || value.len() > inner.capacity_bytes {
            return;
        }

        let seq = inner.next_seq;
        inner.next_seq += 1;

        if let Some(old) = inner.entries.remove(&key) {
            inner.used_bytes = inner.used_bytes.saturating_sub(old.value.len());
        }

        let needed = value.len();
        while inner.used_bytes + needed > inner.capacity_bytes {
            let Some((evict_key, evict_seq)) = inner.lru_queue.pop_front() else {
                break;
            };
            let should_evict = inner
                .entries
                .get(&evict_key)
                .is_some_and(|e| e.access_seq == evict_seq);
            if should_evict {
                if let Some(removed) = inner.entries.remove(&evict_key) {
                    inner.used_bytes = inner.used_bytes.saturating_sub(removed.value.len());
                }
            }
        }

        inner.used_bytes += needed;
        inner.entries.insert(
            key,
            CacheEntry {
                value,
                access_seq: seq,
            },
        );
        inner.lru_queue.push_back((key, seq));
    }

    /// Invalidates all blocks belonging to a retired/compacted SSTable.
    pub fn evict_table(&self, sstable_id: u64) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        let keys_to_remove: Vec<BlockCacheKey> = inner
            .entries
            .keys()
            .copied()
            .filter(|k| k.sstable_id == sstable_id)
            .collect();
        for key in keys_to_remove {
            if let Some(removed) = inner.entries.remove(&key) {
                inner.used_bytes = inner.used_bytes.saturating_sub(removed.value.len());
            }
        }
    }

    /// Returns `(hits, misses, used_bytes)` telemetry for observability.
    #[must_use]
    pub fn stats(&self) -> (u64, u64, usize) {
        self.inner
            .lock()
            .map_or((0, 0, 0), |g| (g.hits, g.misses, g.used_bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_cache_evicts_lru() {
        let cache = BlockCache::new(10);
        let k1 = BlockCacheKey {
            sstable_id: 1,
            offset: 0,
        };
        let k2 = BlockCacheKey {
            sstable_id: 1,
            offset: 10,
        };
        let k3 = BlockCacheKey {
            sstable_id: 1,
            offset: 20,
        };

        cache.insert(k1, Bytes::from_static(b"12345"));
        cache.insert(k2, Bytes::from_static(b"67890"));
        // Touch k1 so k2 becomes LRU.
        assert_eq!(cache.get(k1), Some(Bytes::from_static(b"12345")));

        cache.insert(k3, Bytes::from_static(b"abcde"));
        assert_eq!(cache.get(k2), None);
        assert_eq!(cache.get(k1), Some(Bytes::from_static(b"12345")));
        assert_eq!(cache.get(k3), Some(Bytes::from_static(b"abcde")));
    }
}
