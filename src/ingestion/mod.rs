pub(crate) mod debouncer;
pub(crate) mod tailer;

use crate::adapter::{AdapterRegistry, ParsedEvent};
use crate::storage::Storage;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tailer::{FileTailer, TailerError};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

const DEFAULT_DEBOUNCE_WINDOW: Duration = Duration::from_millis(100);
const DEFAULT_RAW_CHANNEL_CAPACITY: usize = 1024;
const DEFAULT_BATCH_CHANNEL_CAPACITY: usize = 64;
const DEFAULT_MAX_BATCH_SIZE: usize = 256;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TailerMetrics {
    pub(crate) files_processed: u64,
    pub(crate) records_ingested: u64,
    pub(crate) bytes_read: u64,
    pub(crate) parse_errors: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub(crate) struct IngestionSnapshot {
    pub(crate) files_processed: u64,
    pub(crate) records_ingested: u64,
    pub(crate) bytes_read: u64,
    pub(crate) parse_errors: u64,
    pub(crate) dropped_events: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct IngestionMonitor {
    tailer_rx: watch::Receiver<TailerMetrics>,
    dropped_rx: watch::Receiver<u64>,
}

impl IngestionMonitor {
    pub(crate) fn new(
        tailer_rx: watch::Receiver<TailerMetrics>,
        dropped_rx: watch::Receiver<u64>,
    ) -> Self {
        Self {
            tailer_rx,
            dropped_rx,
        }
    }

    #[cfg(test)]
    pub(crate) fn inert() -> Self {
        let (_tailer_tx, tailer_rx) = watch::channel(TailerMetrics::default());
        let (_dropped_tx, dropped_rx) = watch::channel(0_u64);
        Self {
            tailer_rx,
            dropped_rx,
        }
    }

    pub(crate) fn snapshot(&self) -> IngestionSnapshot {
        let tailer = *self.tailer_rx.borrow();
        let dropped_events = *self.dropped_rx.borrow();
        IngestionSnapshot {
            files_processed: tailer.files_processed,
            records_ingested: tailer.records_ingested,
            bytes_read: tailer.bytes_read,
            parse_errors: tailer.parse_errors,
            dropped_events,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IngestionConfig {
    pub(crate) debounce_window: Duration,
    pub(crate) raw_channel_capacity: usize,
    pub(crate) batch_channel_capacity: usize,
    pub(crate) max_batch_size: usize,
}

impl Default for IngestionConfig {
    fn default() -> Self {
        Self {
            debounce_window: DEFAULT_DEBOUNCE_WINDOW,
            raw_channel_capacity: DEFAULT_RAW_CHANNEL_CAPACITY,
            batch_channel_capacity: DEFAULT_BATCH_CHANNEL_CAPACITY,
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
        }
    }
}

#[derive(Debug)]
pub(crate) struct IngestionHandle {
    debouncer_task: JoinHandle<()>,
    worker_task: JoinHandle<()>,
}

impl IngestionHandle {
    /// Awaits clean completion of the debouncer and blocking tailer worker.
    ///
    /// Callers must drop the watcher's raw event sender first so the debouncer
    /// can drain and close the batch channel.
    pub(crate) async fn shutdown(self) {
        if let Err(err) = self.debouncer_task.await {
            warn!(error = %err, "ingestion debouncer task failed");
        }
        if let Err(err) = self.worker_task.await {
            warn!(error = %err, "ingestion worker task failed");
        }
    }
}

pub(crate) async fn start_pipeline(
    storage: Storage,
    registry: AdapterRegistry,
    initial_roots: Vec<PathBuf>,
    rx_raw: mpsc::Receiver<PathBuf>,
    config: IngestionConfig,
    metrics_tx: watch::Sender<TailerMetrics>,
) -> Result<IngestionHandle, TailerError> {
    let checkpoints = storage
        .load_checkpoints_async()
        .await
        .map_err(TailerError::Storage)?;
    let mut tailer = FileTailer::with_checkpoints(storage, registry, checkpoints, metrics_tx);
    let (tx_batches, mut rx_batches) = mpsc::channel(config.batch_channel_capacity.max(1));

    let debouncer_task = tokio::spawn(debouncer::run_debouncer(
        rx_raw,
        tx_batches,
        config.debounce_window,
        config.max_batch_size,
    ));

    let worker_task = tokio::task::spawn_blocking(move || {
        for path in tailer::collect_files(&initial_roots) {
            if let Err(err) = tailer.ingest_path(&path, log_event) {
                warn!(path = %path.display(), error = %err, "initial ingestion failed");
            }
        }

        while let Some(batch) = rx_batches.blocking_recv() {
            for path in batch {
                if let Err(err) = tailer.ingest_path(&path, log_event) {
                    warn!(path = %path.display(), error = %err, "incremental ingestion failed");
                }
            }
        }
    });

    Ok(IngestionHandle {
        debouncer_task,
        worker_task,
    })
}

fn log_event(path: &Path, event: &ParsedEvent<'_>) {
    debug!(
        path = %path.display(),
        event_type = event.event_type.as_deref().unwrap_or(""),
        tool = event.tool.as_deref().unwrap_or(""),
        status = event.status.as_deref().unwrap_or(""),
        duration_ms = ?event.duration_ms,
        "parsed log event"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watcher::PassiveWatcher;
    use std::fs::{self, File};
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    async fn end_to_end_pipeline_ingests_initial_and_live_appended_jsonl() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("token-trail-e2e-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("trace.jsonl");
        let db_path = dir.join("state.duckdb");

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"read_file","status":"ok"}"#)
                .unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(db_path.to_str().unwrap()).unwrap();
        let (tailer_tx, tailer_rx) = watch::channel(TailerMetrics::default());
        let (dropped_tx, dropped_rx) = watch::channel(0_u64);
        let monitor = IngestionMonitor::new(tailer_rx, dropped_rx);

        let config = IngestionConfig {
            debounce_window: Duration::from_millis(25),
            ..IngestionConfig::default()
        };
        let (tx_raw, rx_raw) = mpsc::channel(config.raw_channel_capacity);
        let watch_paths = vec![dir.clone()];

        let watcher = PassiveWatcher::start(&watch_paths, tx_raw, dropped_tx).unwrap();
        let handle = start_pipeline(
            storage.clone(),
            AdapterRegistry::with_defaults(),
            watcher.active_paths().to_vec(),
            rx_raw,
            config,
            tailer_tx,
        )
        .await
        .unwrap();

        wait_until(Duration::from_secs(3), || {
            monitor.snapshot().records_ingested == 1
        })
        .await;

        {
            let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
            f.write_all(br#"{"tool":"run_command","status":"ok"}"#)
                .unwrap();
            f.write_all(b"\n").unwrap();
        }

        wait_until(Duration::from_secs(3), || {
            monitor.snapshot().records_ingested == 2
        })
        .await;

        drop(watcher);
        handle.shutdown().await;

        let (checkpoints, counts) = tokio::task::spawn_blocking({
            let storage = storage.clone();
            move || {
                Ok::<_, crate::storage::StorageError>((
                    storage.load_checkpoints()?,
                    storage.table_counts()?,
                ))
            }
        })
        .await
        .unwrap()
        .unwrap();
        let canonical = fs::canonicalize(&log_path).unwrap();
        assert!(checkpoints.contains_key(&canonical));
        assert_eq!(counts.events, 2);
        assert_eq!(counts.tool_invocations, 2);

        storage.shutdown().await;
        let _ = fs::remove_dir_all(&dir);
    }

    async fn wait_until(timeout: Duration, condition: impl Fn() -> bool) {
        let start = tokio::time::Instant::now();
        while !condition() {
            assert!(
                start.elapsed() < timeout,
                "timed out waiting for ingestion condition"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
