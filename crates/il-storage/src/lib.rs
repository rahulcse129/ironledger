//! `il-storage`: Crash-safe, leveled LSM-tree storage engine for Ironledger.
//!
//! Designed with zero `unsafe` code (`#![forbid(unsafe_code)]`) and an abstract
//! [`StorageBackend`](fs::StorageBackend) boundary so production Linux/AWS EBS
//! filesystems and deterministic fault-injecting simulation disks run the exact
//! same storage engine code.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod bloom;
pub mod cache;
pub mod engine;
pub mod error;
pub mod fs;
pub mod manifest;
pub mod memtable;
pub mod merge;
pub mod sstable;
pub mod wal;

pub use engine::{LsmConfig, LsmEngine, StorageStats, WriteOp};
pub use error::{Result, StorageError};
pub use fs::{LocalFsFile, LocalFsStorage, StorageBackend, StorageFile};
pub use wal::FsyncPolicy;
