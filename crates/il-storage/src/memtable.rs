//! In-memory sorted MemTable backed by `BTreeMap`.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;

/// Entry stored in the MemTable and SSTables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueEntry {
    /// Live value with its write sequence number.
    Put {
        /// Monotonic write sequence number.
        seq: u64,
        /// Value payload.
        value: Bytes,
    },
    /// Deletion tombstone with its write sequence number.
    Delete {
        /// Monotonic write sequence number.
        seq: u64,
    },
}

impl ValueEntry {
    /// Returns the sequence number of this entry.
    #[must_use]
    pub fn seq(&self) -> u64 {
        match self {
            Self::Put { seq, .. } | Self::Delete { seq } => *seq,
        }
    }

    /// Returns `true` if this entry is a deletion tombstone.
    #[must_use]
    pub fn is_tombstone(&self) -> bool {
        matches!(self, Self::Delete { .. })
    }

    /// Returns the value slice if this is a `Put`.
    #[must_use]
    pub fn value(&self) -> Option<&Bytes> {
        match self {
            Self::Put { value, .. } => Some(value),
            Self::Delete { .. } => None,
        }
    }
}

/// In-memory sorted write buffer that flushes to an immutable SSTable once its
/// approximate memory footprint exceeds the configured threshold.
#[derive(Debug, Clone, Default)]
pub struct MemTable {
    entries: BTreeMap<Bytes, ValueEntry>,
    approx_bytes: usize,
    max_seq: u64,
}

impl MemTable {
    /// Creates an empty MemTable.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or updates a key with a `Put` entry.
    pub fn put(&mut self, key: Bytes, value: Bytes, seq: u64) {
        self.insert_entry(key, ValueEntry::Put { seq, value });
    }

    /// Marks a key as deleted with a tombstone.
    pub fn delete(&mut self, key: Bytes, seq: u64) {
        self.insert_entry(key, ValueEntry::Delete { seq });
    }

    /// Inserts an arbitrary [`ValueEntry`], keeping the entry if its sequence
    /// number is newer or equal.
    pub fn insert_entry(&mut self, key: Bytes, entry: ValueEntry) {
        let new_val_len = entry.value().map_or(0, Bytes::len);
        self.max_seq = self.max_seq.max(entry.seq());
        if let Some(prev) = self.entries.get(&key) {
            if prev.seq() > entry.seq() {
                return;
            }
            let prev_val_len = prev.value().map_or(0, Bytes::len);
            self.approx_bytes = self.approx_bytes.saturating_sub(prev_val_len) + new_val_len;
        } else {
            // 16 bytes accounts for sequence/metadata overhead per entry.
            self.approx_bytes += key.len() + new_val_len + 16;
        }
        self.entries.insert(key, entry);
    }

    /// Looks up a key in the MemTable.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&ValueEntry> {
        self.entries.get(key)
    }

    /// Returns the approximate memory size in bytes.
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    /// Returns the number of distinct keys in the MemTable.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the MemTable contains no keys.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Highest sequence number observed in this MemTable.
    #[must_use]
    pub fn max_seq(&self) -> u64 {
        self.max_seq
    }

    /// Iterates over all entries in ascending key order.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &ValueEntry)> {
        self.entries.iter()
    }

    /// Iterates over a half-open `[start, end)` key range in ascending order.
    pub fn range(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = (&Bytes, &ValueEntry)> {
        if start >= end {
            return self
                .entries
                .range::<[u8], _>((Bound::Excluded(start), Bound::Excluded(start)));
        }
        self.entries
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
    }

    /// Iterates over all entries starting at `start` (inclusive) in ascending order.
    pub fn range_from(&self, start: &[u8]) -> impl Iterator<Item = (&Bytes, &ValueEntry)> {
        self.entries
            .range::<[u8], _>((Bound::Included(start), Bound::Unbounded))
    }
}
