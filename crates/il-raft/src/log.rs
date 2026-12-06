//! In-memory Raft log representation supporting snapshot base offsets and
//! fast term-based conflict resolution.

use crate::types::{LogEntry, LogIndex, SnapshotMeta, Term};

/// Pure in-memory view of a node's Raft log starting after `snapshot.last_included_index`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftLog {
    snapshot: SnapshotMeta,
    /// Contiguous entries starting at `snapshot.last_included_index + 1`.
    entries: Vec<LogEntry>,
}

impl Default for RaftLog {
    fn default() -> Self {
        Self::new(SnapshotMeta::default(), Vec::new())
    }
}

impl RaftLog {
    /// Constructs a `RaftLog` from recovered snapshot metadata and trailing entries.
    #[must_use]
    pub fn new(snapshot: SnapshotMeta, entries: Vec<LogEntry>) -> Self {
        Self { snapshot, entries }
    }

    /// Snapshot boundary metadata.
    #[must_use]
    pub fn snapshot_meta(&self) -> SnapshotMeta {
        self.snapshot
    }

    /// Index of the first entry actually stored in memory (or `last_included_index + 1`).
    #[must_use]
    pub fn first_index(&self) -> LogIndex {
        self.snapshot.last_included_index + 1
    }

    /// Highest log index known (either in `entries` or in `snapshot`).
    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.entries
            .last()
            .map_or(self.snapshot.last_included_index, |e| e.index)
    }

    /// Term of `last_index()` (0 if log and snapshot are empty).
    #[must_use]
    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map_or(self.snapshot.last_included_term, |e| e.term)
    }

    /// Returns the term of the entry at `index`, if known (either in memory or at the snapshot boundary).
    #[must_use]
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot.last_included_index {
            return Some(self.snapshot.last_included_term);
        }
        if index < self.snapshot.last_included_index {
            return None;
        }
        let offset = usize::try_from(index - self.first_index()).ok()?;
        self.entries.get(offset).map(|e| e.term)
    }

    /// Returns a reference to the entry at `index` if present in memory.
    #[must_use]
    pub fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index < self.first_index() {
            return None;
        }
        let offset = usize::try_from(index - self.first_index()).ok()?;
        self.entries.get(offset)
    }

    /// Returns a slice of entries starting at `from_index`, capped at `max_count`.
    #[must_use]
    pub fn slice_from(&self, from_index: LogIndex, max_count: usize) -> Vec<LogEntry> {
        if from_index < self.first_index() || from_index > self.last_index() {
            return Vec::new();
        }
        let start = (from_index - self.first_index()) as usize;
        let end = (start + max_count).min(self.entries.len());
        self.entries[start..end].to_vec()
    }

    /// Returns a slice of entries within `[from_index, to_index]` inclusive.
    #[must_use]
    pub fn slice_range(&self, from_index: LogIndex, to_index: LogIndex) -> Vec<LogEntry> {
        if to_index < from_index || to_index < self.first_index() {
            return Vec::new();
        }
        let clamped_from = from_index.max(self.first_index());
        if clamped_from > self.last_index() {
            return Vec::new();
        }
        let start = (clamped_from - self.first_index()) as usize;
        let end = ((to_index - self.first_index()) as usize + 1).min(self.entries.len());
        self.entries[start..end].to_vec()
    }

    /// Appends a single entry (must have `entry.index == last_index() + 1`).
    pub fn push(&mut self, entry: LogEntry) {
        debug_assert_eq!(entry.index, self.last_index() + 1);
        self.entries.push(entry);
    }

    /// Truncates all entries at and after `from_index`.
    pub fn truncate_from(&mut self, from_index: LogIndex) {
        if from_index <= self.snapshot.last_included_index {
            self.entries.clear();
            return;
        }
        let keep = (from_index - self.first_index()) as usize;
        if keep < self.entries.len() {
            self.entries.truncate(keep);
        }
    }

    /// Advances the snapshot boundary to `meta`, discarding covered log entries.
    pub fn compact_to(&mut self, meta: SnapshotMeta) {
        if meta.last_included_index <= self.snapshot.last_included_index {
            return;
        }
        let drop_count = (meta.last_included_index - self.snapshot.last_included_index) as usize;
        if drop_count >= self.entries.len() {
            self.entries.clear();
        } else {
            self.entries.drain(0..drop_count);
        }
        self.snapshot = meta;
    }

    /// Resets the log to a freshly installed snapshot (discarding any conflicting entries).
    pub fn reset_to_snapshot(&mut self, meta: SnapshotMeta) {
        self.entries.clear();
        self.snapshot = meta;
    }

    /// Finds the first index in the log that shares `term` (for fast conflict rollback).
    #[must_use]
    pub fn first_index_of_term(&self, term: Term) -> LogIndex {
        for entry in &self.entries {
            if entry.term == term {
                return entry.index;
            }
        }
        self.first_index()
    }

    /// Finds the last index in the log with `entry.term == term`, if any.
    #[must_use]
    pub fn last_index_of_term(&self, term: Term) -> Option<LogIndex> {
        self.entries
            .iter()
            .rev()
            .find(|e| e.term == term)
            .map(|e| e.index)
    }

    /// Checks whether `(last_log_index, last_log_term)` is at least as up-to-date
    /// as this node's log (Raft §5.4.1).
    #[must_use]
    pub fn is_up_to_date(&self, candidate_last_index: LogIndex, candidate_last_term: Term) -> bool {
        let my_term = self.last_term();
        let my_index = self.last_index();
        candidate_last_term > my_term
            || (candidate_last_term == my_term && candidate_last_index >= my_index)
    }
}
