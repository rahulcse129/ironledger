//! Error types for `il-storage`.

use thiserror::Error;

/// Result alias for storage operations.
pub type Result<T> = std::result::Result<T, StorageError>;

/// Errors produced by the storage engine and its underlying I/O backend.
#[derive(Debug, Error)]
pub enum StorageError {
    /// Underlying I/O or simulated disk error.
    #[error("I/O error during {op}: {message}")]
    Io {
        /// Operation that failed.
        op: &'static str,
        /// Human-readable error message.
        message: String,
    },

    /// Corrupted record, block, SSTable, or manifest detected via checksum or magic mismatch.
    #[error("data corruption in {context}: {detail}")]
    Corruption {
        /// File or subsystem where corruption was detected.
        context: &'static str,
        /// Description of the mismatch.
        detail: String,
    },

    /// Requested file does not exist.
    #[error("file not found: {0}")]
    NotFound(String),

    /// Invalid configuration or argument supplied by caller.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Serialization or deserialization error.
    #[error("codec error: {0}")]
    Codec(String),
}

impl StorageError {
    /// Construct an I/O error from a standard `std::io::Error`.
    #[must_use]
    pub fn from_io(op: &'static str, err: &std::io::Error) -> Self {
        Self::Io {
            op,
            message: err.to_string(),
        }
    }
}
