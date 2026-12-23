mod analytics;
mod drilldown;
mod schema;

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) use analytics::SummaryReport;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) use drilldown::{EventContext, SessionDetail, SessionSummary};
use duckdb::Connection;
pub(crate) use schema::EventRecord;
#[cfg(test)]
pub(crate) use schema::TableCounts;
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
    #[cfg(test)]
    SaveCheckpoint {
        path: String,
        checkpoint: FileCheckpoint,
        reply: oneshot::Sender<Result<(), duckdb::Error>>,
    },
    PersistBatch {
        path: String,
        checkpoint: FileCheckpoint,
        events: Vec<EventRecord>,
        reply: oneshot::Sender<Result<(), duckdb::Error>>,
    },
    #[cfg(test)]
    TableCounts {
        reply: oneshot::Sender<Result<TableCounts, duckdb::Error>>,
    },
    #[cfg_attr(not(test), allow(dead_code))]
    Summary {
        window_secs: u64,
        reply: oneshot::Sender<Result<SummaryReport, duckdb::Error>>,
    },
    #[cfg_attr(not(test), allow(dead_code))]
    Sessions {
        limit: u64,
        offset: u64,
        reply: oneshot::Sender<Result<Vec<SessionSummary>, duckdb::Error>>,
    },
    #[cfg_attr(not(test), allow(dead_code))]
    SessionDetail {
        session_id: String,
        limit: u64,
        offset: u64,
        reply: oneshot::Sender<Result<Option<SessionDetail>, duckdb::Error>>,
    },
    #[cfg_attr(not(test), allow(dead_code))]
    EventContext {
        event_id: u64,
        context_lines: u64,
        reply: oneshot::Sender<Result<Option<EventContext>, duckdb::Error>>,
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
        schema::init_schema(&conn).map_err(StorageError::InitSchema)?;
        let next_event_id = schema::load_next_event_id(&conn).map_err(StorageError::InitSchema)?;

        let (tx, rx) = mpsc::channel(STORAGE_CHANNEL_CAPACITY);
        std::thread::Builder::new()
            .name("token-trail-duckdb".to_owned())
            .spawn(move || run_worker(conn, next_event_id, rx))
            .map_err(StorageError::SpawnThread)?;

        Ok(Self { tx })
    }

    pub(crate) async fn duckdb_version(&self) -> Result<String, StorageError> {
        self.send_query(|reply| StorageRequest::Version { reply })
            .await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn summary_async(
        &self,
        window_secs: u64,
    ) -> Result<SummaryReport, StorageError> {
        self.send_query(|reply| StorageRequest::Summary { window_secs, reply })
            .await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn sessions_async(
        &self,
        limit: u64,
        offset: u64,
    ) -> Result<Vec<SessionSummary>, StorageError> {
        self.send_query(|reply| StorageRequest::Sessions {
            limit,
            offset,
            reply,
        })
        .await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn session_detail_async(
        &self,
        session_id: String,
        limit: u64,
        offset: u64,
    ) -> Result<Option<SessionDetail>, StorageError> {
        self.send_query(|reply| StorageRequest::SessionDetail {
            session_id,
            limit,
            offset,
            reply,
        })
        .await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn event_context_async(
        &self,
        event_id: u64,
        context_lines: u64,
    ) -> Result<Option<EventContext>, StorageError> {
        self.send_query(|reply| StorageRequest::EventContext {
            event_id,
            context_lines,
            reply,
        })
        .await
    }

    async fn send_query<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, duckdb::Error>>) -> StorageRequest,
    ) -> Result<T, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(make(reply))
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

    #[cfg(test)]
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

    pub(crate) fn persist_batch(
        &self,
        path: &Path,
        checkpoint: FileCheckpoint,
        events: Vec<EventRecord>,
    ) -> Result<(), StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .blocking_send(StorageRequest::PersistBatch {
                path: path.to_string_lossy().into_owned(),
                checkpoint,
                events,
                reply,
            })
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.blocking_recv()
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Checkpoint)
    }

    #[cfg(test)]
    pub(crate) fn table_counts(&self) -> Result<TableCounts, StorageError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .blocking_send(StorageRequest::TableCounts { reply })
            .map_err(|_| StorageError::WorkerClosed)?;
        rx.blocking_recv()
            .map_err(|_| StorageError::WorkerClosed)?
            .map_err(StorageError::Query)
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

fn run_worker(conn: Connection, mut next_event_id: u64, mut rx: mpsc::Receiver<StorageRequest>) {
    while let Some(req) = rx.blocking_recv() {
        match req {
            StorageRequest::Version { reply } => {
                let _ = reply.send(query_version(&conn));
            }
            StorageRequest::LoadCheckpoints { reply } => {
                let _ = reply.send(load_checkpoints_from_conn(&conn));
            }
            #[cfg(test)]
            StorageRequest::SaveCheckpoint {
                path,
                checkpoint,
                reply,
            } => {
                let _ = reply.send(save_checkpoint_on_conn(&conn, &path, checkpoint));
            }
            StorageRequest::PersistBatch {
                path,
                checkpoint,
                events,
                reply,
            } => {
                let _ = reply.send(schema::persist_batch_on_conn(
                    &conn,
                    &path,
                    checkpoint,
                    &events,
                    &mut next_event_id,
                ));
            }
            #[cfg(test)]
            StorageRequest::TableCounts { reply } => {
                let _ = reply.send(schema::query_table_counts(&conn));
            }
            StorageRequest::Summary { window_secs, reply } => {
                let _ = reply.send(analytics::query_summary(&conn, window_secs));
            }
            StorageRequest::Sessions {
                limit,
                offset,
                reply,
            } => {
                let _ = reply.send(drilldown::query_sessions(&conn, limit, offset));
            }
            StorageRequest::SessionDetail {
                session_id,
                limit,
                offset,
                reply,
            } => {
                let _ = reply.send(drilldown::query_session_detail(
                    &conn,
                    &session_id,
                    limit,
                    offset,
                ));
            }
            StorageRequest::EventContext {
                event_id,
                context_lines,
                reply,
            } => {
                let _ = reply.send(drilldown::query_event_context(
                    &conn,
                    event_id,
                    context_lines,
                ));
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

    fn sample_event(
        file_offset: u64,
        session_id: &str,
        tool: Option<&str>,
        duration_ms: Option<u64>,
        input_tokens: Option<u64>,
    ) -> EventRecord {
        EventRecord {
            file_offset,
            timestamp: None,
            session_id: Some(session_id.to_owned()),
            event_type: Some("event".to_owned()),
            level: Some("info".to_owned()),
            tool: tool.map(str::to_owned),
            status: Some("ok".to_owned()),
            message: None,
            duration_ms,
            input_tokens,
            output_tokens: None,
            exit_code: None,
        }
    }

    #[test]
    fn persists_batch_into_normalized_tables_and_updates_checkpoint() {
        let storage = Storage::open(":memory:").expect("in-memory duckdb should open");
        let path = Path::new("/tmp/session.jsonl");
        let cp1 = FileCheckpoint {
            file_dev: Some(1),
            file_ino: Some(42),
            byte_offset: 90,
        };
        let events = vec![
            sample_event(50, "sess-1", Some("read_file"), Some(12), Some(100)),
            sample_event(90, "sess-1", None, None, None),
        ];
        storage.persist_batch(path, cp1, events).unwrap();
        assert_eq!(
            storage.table_counts().unwrap(),
            TableCounts {
                sessions: 1,
                events: 2,
                tool_invocations: 1,
                token_metrics: 1,
            }
        );
        assert_eq!(storage.load_checkpoints().unwrap().get(path), Some(&cp1));

        let cp2 = FileCheckpoint {
            byte_offset: 130,
            ..cp1
        };
        let batch2 = vec![sample_event(130, "sess-1", None, Some(250), Some(50))];
        storage.persist_batch(path, cp2, batch2).unwrap();
        assert_eq!(
            storage.table_counts().unwrap(),
            TableCounts {
                sessions: 1,
                events: 3,
                tool_invocations: 1,
                token_metrics: 2,
            }
        );
        storage.shutdown_blocking();
    }

    #[test]
    fn continues_event_ids_across_storage_reopen() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("token-trail-schema-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("state.duckdb");
        let db_str = db_path.to_str().unwrap();
        let log_path = Path::new("/tmp/reopen.jsonl");
        let cp = FileCheckpoint {
            file_dev: None,
            file_ino: None,
            byte_offset: 10,
        };

        {
            let storage = Storage::open(db_str).unwrap();
            let batch = vec![sample_event(10, "sess-reopen", Some("rg"), Some(5), None)];
            storage.persist_batch(log_path, cp, batch).unwrap();
            storage.shutdown_blocking();
        }
        {
            let storage = Storage::open(db_str).unwrap();
            let batch = vec![sample_event(20, "sess-reopen", Some("rg"), Some(5), None)];
            storage.persist_batch(log_path, cp, batch).unwrap();
            let counts = storage.table_counts().unwrap();
            assert_eq!(counts.events, 2);
            assert_eq!(counts.tool_invocations, 2);
            assert_eq!(counts.token_metrics, 2);
            storage.shutdown_blocking();
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
