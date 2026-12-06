//! K-way merge iterator combining MemTable and SSTables (newest sequence wins).

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use bytes::Bytes;

use crate::error::Result;
use crate::memtable::ValueEntry;

/// Uniform cursor abstraction over any sorted entry source (MemTable or SSTable).
pub trait EntrySource {
    /// Pulls the next `(Bytes, ValueEntry)` in ascending key order.
    fn next_item(&mut self) -> Result<Option<(Bytes, ValueEntry)>>;
}

/// [`EntrySource`] backed by a materialized slice/vec (used for MemTable snapshots).
pub struct VecSource {
    items: Vec<(Bytes, ValueEntry)>,
    idx: usize,
}

impl VecSource {
    /// Wraps a sorted vector of `(Bytes, ValueEntry)` items.
    #[must_use]
    pub fn new(items: Vec<(Bytes, ValueEntry)>) -> Self {
        Self { items, idx: 0 }
    }
}

impl EntrySource for VecSource {
    fn next_item(&mut self) -> Result<Option<(Bytes, ValueEntry)>> {
        if self.idx < self.items.len() {
            let item = self.items[self.idx].clone();
            self.idx += 1;
            Ok(Some(item))
        } else {
            Ok(None)
        }
    }
}

struct HeapItem {
    key: Bytes,
    entry: ValueEntry,
    source_idx: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.entry.seq() == other.entry.seq()
            && self.source_idx == other.source_idx
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Ascending by key, then DESCENDING by seq so the newest version pops first.
        match self.key.cmp(&other.key) {
            Ordering::Equal => match other.entry.seq().cmp(&self.entry.seq()) {
                Ordering::Equal => self.source_idx.cmp(&other.source_idx),
                ord => ord,
            },
            ord => ord,
        }
    }
}

/// Merges multiple sorted [`EntrySource`] streams in ascending key order, keeping
/// only the newest [`ValueEntry`] (highest `seq`) per distinct key.
pub struct MergeIterator<'a> {
    sources: Vec<Box<dyn EntrySource + 'a>>,
    heap: BinaryHeap<Reverse<HeapItem>>,
    last_key: Option<Bytes>,
}

impl<'a> MergeIterator<'a> {
    /// Initializes a merge iterator across `sources`.
    pub fn new(mut sources: Vec<Box<dyn EntrySource + 'a>>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some((key, entry)) = src.next_item()? {
                heap.push(Reverse(HeapItem {
                    key,
                    entry,
                    source_idx: idx,
                }));
            }
        }
        Ok(Self {
            sources,
            heap,
            last_key: None,
        })
    }

    /// Returns the next distinct key and its newest [`ValueEntry`] (including tombstones).
    pub fn next_entry(&mut self) -> Result<Option<(Bytes, ValueEntry)>> {
        while let Some(Reverse(top)) = self.heap.pop() {
            let src_idx = top.source_idx;
            if let Some((next_k, next_v)) = self.sources[src_idx].next_item()? {
                self.heap.push(Reverse(HeapItem {
                    key: next_k,
                    entry: next_v,
                    source_idx: src_idx,
                }));
            }

            if self.last_key.as_ref().is_some_and(|prev| prev == &top.key) {
                // Older version of an already-emitted key.
                continue;
            }
            self.last_key = Some(top.key.clone());
            return Ok(Some((top.key, top.entry)));
        }
        Ok(None)
    }
}
