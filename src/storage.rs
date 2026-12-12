use duckdb::Connection;
use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use tokio::sync::{mpsc, oneshot};

const STORAGE_CHANNEL_CAPACITY: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileCheckpoint {
    pub(crate) file_dev: Option<u64>,
    pub(crate) file_ino: Option<u64>,
    pub(crate) byte_offset: u64,
}

#[derive(Debug)]
pub(crate) enum StorageError {
    CreateDir { path: PathBuf, source: io::Error },
    Open { path: String, source: duckdb::Error },
    InitSchema(duckdb::Error),
    Query(duckdb::Error),
    Checkpoint(duckdb::Error),
    SpawnThread(io::Error),
    WorkerClosed,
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
            Self::InitSchema(source) => {
                write!(f, "failed to initialize duckdb schema: {source}")
            }
            Self::Query(source) => write!(f, "failed to query duckdb version: {source}"),
            Self::Checkpoint(source) => {
                write!(f, "failed to read or write ingestion checkpoint: {source}")
            }
            Self::SpawnThread(source) => {
                write!(f, "failed to spawn duckdb worker thread: {source}")
            }
            Self::WorkerClosed => f.write_str("duckdb worker thread has stopped"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CreateDir { source, .. } | Self::SpawnThread(source) => Some(source),
            Self::Open { source, .. }
            | Self::InitSchema(source)
            | Self::Query(source)
            | Self::Checkpoint(source) => Some(source),
            Self::WorkerClosed => None,
        }
    }
}

enum StorageRequest {
    Version {
        reply: oneshot::Sender<Result<String, duckdb::Error>>,
    },
    LoadCheckpoints {
        reply: oneshot::Sender<Result<HashMap<PathBuf, FileCheckpoint>, duckdb::Error>>,
    },
    SaveCheckpoint {
        path: String,
        checkpoint: FileCheckpoint,
        reply: oneshot::Sender<Result<(), duckdb::Error>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct Storage {
    tx: mpsc::Sender<StorageRequest>,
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

        let _ = query_version(&conn).map_err(StorageError::Query)?;
        init_checkpoints_table(&conn).map_err(StorageError::InitSchema)?;

        let (tx, rx) = mpsc::channel(STORAGE_CHANNEL_CAPACITY);
        std::thread::Builder::new()
            .name("token-trail-duckdb".to_owned())
            .spawn(move || run_worker(conn, rx))
            .map_err(StorageError::SpawnThread)?;

        Ok(Self { tx })
    }

    pub(crate) async fn duckdb_version(&self) -> Result<String, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(StorageRequest::Version { reply })
            .await
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.await
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Query)
    }

    #[cfg(test)]
    pub(crate) fn duckdb_version_blocking(&self) -> Result<String, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .blocking_send(StorageRequest::Version { reply })
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.blocking_recv()
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Query)
    }

    pub(crate) async fn load_checkpoints_async(
        &self,
    ) -> Result<HashMap<PathBuf, FileCheckpoint>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(StorageRequest::LoadCheckpoints { reply })
            .await
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.await
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Checkpoint)
    }

    #[cfg(test)]
    pub(crate) fn load_checkpoints(
        &self,
    ) -> Result<HashMap<PathBuf, FileCheckpoint>, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .blocking_send(StorageRequest::LoadCheckpoints { reply })
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.blocking_recv()
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Checkpoint)
    }

    pub(crate) fn save_checkpoint(
        &self,
        path: &Path,
        checkpoint: FileCheckpoint,
    ) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .blocking_send(StorageRequest::SaveCheckpoint {
                path: path.to_string_lossy().into_owned(),
                checkpoint,
                reply,
            })
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.blocking_recv()
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Checkpoint)
    }

    pub(crate) async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(StorageRequest::Shutdown { reply })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn shutdown_blocking(&self) {
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .blocking_send(StorageRequest::Shutdown { reply })
            .is_ok()
        {
            let _ = rx.blocking_recv();
        }
    }
}

fn run_worker(conn: Connection, mut rx: mpsc::Receiver<StorageRequest>) {
    while let Some(req) = rx.blocking_recv() {
        match req {
            StorageRequest::Version { reply } => {
                let _ = reply.send(query_version(&conn));
            }
            StorageRequest::LoadCheckpoints { reply } => {
                let _ = reply.send(load_checkpoints_from_conn(&conn));
            }
            StorageRequest::SaveCheckpoint {
                path,
                checkpoint,
                reply,
            } => {
                let _ = reply.send(save_checkpoint_on_conn(&conn, &path, checkpoint));
            }
            StorageRequest::Shutdown { reply } => {
                drop(conn);
                let _ = reply.send(());
                break;
            }
        }
    }
}

fn query_version(conn: &Connection) -> Result<String, duckdb::Error> {
    conn.query_row("SELECT version()", [], |row| row.get::<_, String>(0))
}

fn init_checkpoints_table(conn: &Connection) -> Result<(), duckdb::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
            path VARCHAR PRIMARY KEY,
            file_dev UBIGINT,
            file_ino UBIGINT,
            byte_offset UBIGINT NOT NULL,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )",
    )
}

fn load_checkpoints_from_conn(
    conn: &Connection,
) -> Result<HashMap<PathBuf, FileCheckpoint>, duckdb::Error> {
    let mut stmt =
        conn.prepare("SELECT path, file_dev, file_ino, byte_offset FROM ingestion_checkpoints")?;
    let rows = stmt.query_map([], |row| {
        let path: String = row.get(0)?;
        let file_dev: Option<u64> = row.get(1)?;
        let file_ino: Option<u64> = row.get(2)?;
        let byte_offset: u64 = row.get(3)?;
        Ok((
            PathBuf::from(path),
            FileCheckpoint {
                file_dev,
                file_ino,
                byte_offset,
            },
        ))
    })?;

    let mut checkpoints = HashMap::new();
    for row in rows {
        let (path, checkpoint) = row?;
        checkpoints.insert(path, checkpoint);
    }
    Ok(checkpoints)
}

fn save_checkpoint_on_conn(
    conn: &Connection,
    path: &str,
    checkpoint: FileCheckpoint,
) -> Result<(), duckdb::Error> {
    conn.execute(
        "INSERT INTO ingestion_checkpoints (path, file_dev, file_ino, byte_offset, updated_at)
         VALUES (?1, ?2, ?3, ?4, now())
         ON CONFLICT (path) DO UPDATE SET
             file_dev = excluded.file_dev,
             file_ino = excluded.file_ino,
             byte_offset = excluded.byte_offset,
             updated_at = now()",
        duckdb::params![
            path,
            checkpoint.file_dev,
            checkpoint.file_ino,
            checkpoint.byte_offset
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_in_memory_and_reads_version() {
        let storage = Storage::open(":memory:").expect("in-memory duckdb should open");
        let version = storage
            .duckdb_version_blocking()
            .expect("version query should succeed");
        assert_ne!(version.trim(), "");
        storage.shutdown_blocking();
    }

    #[test]
    fn saves_updates_and_loads_checkpoints() {
        let storage = Storage::open(":memory:").expect("in-memory duckdb should open");
        let path = Path::new("/tmp/agent.jsonl");

        let initial = FileCheckpoint {
            file_dev: Some(1),
            file_ino: Some(100),
            byte_offset: 64,
        };
        storage
            .save_checkpoint(path, initial)
            .expect("initial checkpoint should save");

        let loaded = storage.load_checkpoints().expect("checkpoints should load");
        assert_eq!(loaded.get(path), Some(&initial));

        let updated = FileCheckpoint {
            file_dev: Some(1),
            file_ino: Some(200),
            byte_offset: 128,
        };
        storage
            .save_checkpoint(path, updated)
            .expect("updated checkpoint should upsert");

        let reloaded = storage
            .load_checkpoints()
            .expect("updated checkpoints should load");
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded.get(path), Some(&updated));

        storage.shutdown_blocking();
    }
}
