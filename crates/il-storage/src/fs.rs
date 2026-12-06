//! Storage trait abstractions and local filesystem backend.
//!
//! All disk I/O passes through [`StorageBackend`] and [`StorageFile`] so that
//! production deployments on Linux/AWS EBS and deterministic fault-injecting
//! simulation tests in `il-sim` execute the exact same storage logic.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use bytes::Bytes;

use crate::error::{Result, StorageError};

/// An abstract open file handle supporting positional reads, sequential appends,
/// and explicit durability barriers (`sync`).
pub trait StorageFile: Send + Sync {
    /// Current length of the file in bytes.
    fn len(&self) -> Result<u64>;

    /// Returns `true` if the file has zero bytes.
    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Reads `len` bytes starting at `offset`.
    /// Returns an error if fewer than `len` bytes are available.
    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes>;

    /// Reads the entire contents of the file from byte 0.
    fn read_all(&self) -> Result<Bytes> {
        let len = usize::try_from(self.len()?).map_err(|_| StorageError::Io {
            op: "read_all",
            message: "file exceeds addressable memory".to_string(),
        })?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.read_at(0, len)
    }

    /// Appends `data` to the end of the file.
    fn append(&mut self, data: &[u8]) -> Result<()>;

    /// Truncates the file to `len` bytes (used during WAL recovery to strip torn tails).
    fn truncate(&mut self, len: u64) -> Result<()>;

    /// Flushes OS buffers to durable storage (`fsync`).
    fn sync(&mut self) -> Result<()>;
}

/// Abstract filesystem/block-storage backend for `il-storage`.
pub trait StorageBackend: Send + Sync {
    /// Concrete file handle type.
    type File: StorageFile;

    /// Opens an existing file in read-only mode.
    fn open_read(&self, name: &str) -> Result<Self::File>;

    /// Opens an existing file for appending, or creates it if missing.
    fn create_or_append(&self, name: &str) -> Result<Self::File>;

    /// Creates or overwrites `name` with `data`, optionally calling `sync` before returning.
    fn write_new(&self, name: &str, data: &[u8], sync: bool) -> Result<()>;

    /// Atomically renames `from` to `to`, replacing `to` if it already exists.
    fn rename(&self, from: &str, to: &str) -> Result<()>;

    /// Removes a file if it exists.
    fn remove(&self, name: &str) -> Result<()>;

    /// Checks whether a file exists.
    fn exists(&self, name: &str) -> Result<bool>;

    /// Lists all regular file names in the storage directory.
    fn list_files(&self) -> Result<Vec<String>>;

    /// Flushes directory metadata entries to durable storage (for atomic renames).
    fn sync_dir(&self) -> Result<()>;
}

/// OS filesystem implementation of [`StorageFile`].
pub struct LocalFsFile {
    file: Mutex<File>,
}

impl StorageFile for LocalFsFile {
    fn len(&self) -> Result<u64> {
        let guard = self.file.lock().map_err(|_| StorageError::Io {
            op: "len",
            message: "file mutex poisoned".to_string(),
        })?;
        let meta = guard
            .metadata()
            .map_err(|e| StorageError::from_io("metadata", &e))?;
        Ok(meta.len())
    }

    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let mut guard = self.file.lock().map_err(|_| StorageError::Io {
            op: "read_at",
            message: "file mutex poisoned".to_string(),
        })?;
        guard
            .seek(SeekFrom::Start(offset))
            .map_err(|e| StorageError::from_io("seek", &e))?;
        let mut buf = vec![0u8; len];
        guard
            .read_exact(&mut buf)
            .map_err(|e| StorageError::from_io("read_exact", &e))?;
        Ok(Bytes::from(buf))
    }

    fn append(&mut self, data: &[u8]) -> Result<()> {
        let mut guard = self.file.lock().map_err(|_| StorageError::Io {
            op: "append",
            message: "file mutex poisoned".to_string(),
        })?;
        guard
            .seek(SeekFrom::End(0))
            .map_err(|e| StorageError::from_io("seek_end", &e))?;
        guard
            .write_all(data)
            .map_err(|e| StorageError::from_io("write_all", &e))?;
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> Result<()> {
        let mut guard = self.file.lock().map_err(|_| StorageError::Io {
            op: "truncate",
            message: "file mutex poisoned".to_string(),
        })?;
        guard
            .set_len(len)
            .map_err(|e| StorageError::from_io("set_len", &e))?;
        guard
            .seek(SeekFrom::End(0))
            .map_err(|e| StorageError::from_io("seek_end", &e))
            .ok();
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        let guard = self.file.lock().map_err(|_| StorageError::Io {
            op: "sync",
            message: "file mutex poisoned".to_string(),
        })?;
        guard
            .sync_all()
            .map_err(|e| StorageError::from_io("sync_all", &e))?;
        Ok(())
    }
}

/// Local OS directory storage backend (portable across Linux/AWS EBS and Windows).
#[derive(Debug, Clone)]
pub struct LocalFsStorage {
    root: PathBuf,
}

impl LocalFsStorage {
    /// Creates or opens a directory as the storage root.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(|e| StorageError::from_io("create_dir_all", &e))?;
        Ok(Self { root })
    }

    /// Returns the root directory path.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn validate_name(name: &str) -> Result<()> {
        if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains("..") {
            return Err(StorageError::InvalidArgument(format!(
                "invalid storage file name: {name}"
            )));
        }
        Ok(())
    }

    fn path_for(&self, name: &str) -> Result<PathBuf> {
        Self::validate_name(name)?;
        Ok(self.root.join(name))
    }
}

impl StorageBackend for LocalFsStorage {
    type File = LocalFsFile;

    fn open_read(&self, name: &str) -> Result<Self::File> {
        let path = self.path_for(name)?;
        if !path.exists() {
            return Err(StorageError::NotFound(name.to_string()));
        }
        let file = OpenOptions::new()
            .read(true)
            .open(&path)
            .map_err(|e| StorageError::from_io("open_read", &e))?;
        Ok(LocalFsFile {
            file: Mutex::new(file),
        })
    }

    fn create_or_append(&self, name: &str) -> Result<Self::File> {
        let path = self.path_for(name)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| StorageError::from_io("create_or_append", &e))?;
        Ok(LocalFsFile {
            file: Mutex::new(file),
        })
    }

    fn write_new(&self, name: &str, data: &[u8], sync: bool) -> Result<()> {
        let path = self.path_for(name)?;
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .map_err(|e| StorageError::from_io("write_new", &e))?;
        file.write_all(data)
            .map_err(|e| StorageError::from_io("write_all", &e))?;
        if sync {
            file.sync_all()
                .map_err(|e| StorageError::from_io("sync_all", &e))?;
        }
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let from_path = self.path_for(from)?;
        let to_path = self.path_for(to)?;
        fs::rename(from_path, to_path).map_err(|e| StorageError::from_io("rename", &e))?;
        Ok(())
    }

    fn remove(&self, name: &str) -> Result<()> {
        let path = self.path_for(name)?;
        if path.exists() {
            fs::remove_file(path).map_err(|e| StorageError::from_io("remove", &e))?;
        }
        Ok(())
    }

    fn exists(&self, name: &str) -> Result<bool> {
        let path = self.path_for(name)?;
        Ok(path.exists())
    }

    fn list_files(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.root).map_err(|e| StorageError::from_io("read_dir", &e))? {
            let entry = entry.map_err(|e| StorageError::from_io("read_dir_entry", &e))?;
            let meta = entry
                .metadata()
                .map_err(|e| StorageError::from_io("entry_metadata", &e))?;
            if meta.is_file() {
                if let Some(name) = entry.file_name().to_str() {
                    names.push(name.to_string());
                }
            }
        }
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self) -> Result<()> {
        #[cfg(unix)]
        {
            let dir = File::open(&self.root).map_err(|e| StorageError::from_io("open_dir", &e))?;
            dir.sync_all()
                .map_err(|e| StorageError::from_io("sync_dir", &e))?;
        }
        Ok(())
    }
}
