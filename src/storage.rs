use duckdb::Connection;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub(crate) enum StorageError {
    CreateDir { path: PathBuf, source: io::Error },
    Open { path: String, source: duckdb::Error },
    Query(duckdb::Error),
    MutexPoisoned,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateDir { path, source } => {
                write!(
                    f,
                    "failed to create db directory '{}': {source}",
                    path.display()
                )
            }
            Self::Open { path, source } => {
                write!(f, "failed to open duckdb at '{path}': {source}")
            }
            Self::Query(source) => write!(f, "failed to query duckdb version: {source}"),
            Self::MutexPoisoned => f.write_str("duckdb connection mutex poisoned"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CreateDir { source, .. } => Some(source),
            Self::Open { source, .. } | Self::Query(source) => Some(source),
            Self::MutexPoisoned => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Storage {
    conn: Arc<Mutex<Connection>>,
}

impl Storage {
    pub(crate) fn open(path: &str) -> Result<Self, StorageError> {
        let conn = if path == ":memory:" {
            Connection::open_in_memory()
        } else {
            if let Some(parent) = Path::new(path)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
            {
                fs::create_dir_all(parent).map_err(|source| StorageError::CreateDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
            Connection::open(path)
        }
        .map_err(|source| StorageError::Open {
            path: path.to_owned(),
            source,
        })?;

        let storage = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        let _ = storage.duckdb_version()?;
        Ok(storage)
    }

    pub(crate) fn duckdb_version(&self) -> Result<String, StorageError> {
        let guard = self.conn.lock().map_err(|_| StorageError::MutexPoisoned)?;
        guard
            .query_row("SELECT version()", [], |row| row.get::<_, String>(0))
            .map_err(StorageError::Query)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_in_memory_and_reads_version() {
        let storage = Storage::open(":memory:").expect("in-memory duckdb should open");
        let version = storage
            .duckdb_version()
            .expect("version query should succeed");
        assert_ne!(version.trim(), "");
    }
}
