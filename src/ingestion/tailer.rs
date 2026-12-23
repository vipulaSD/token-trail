use super::TailerMetrics;
use crate::adapter::{AdapterRegistry, ParsedEvent};
use crate::storage::{EventRecord, FileCheckpoint, Storage, StorageError};
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use tokio::sync::watch;
use tracing::{debug, info, warn};

const INITIAL_LINE_BUF_CAPACITY: usize = 4096;
const STORAGE_BATCH_SIZE: usize = 512;

#[derive(Debug)]
pub(crate) enum TailerError {
    Io { path: PathBuf, source: io::Error },
    Storage(StorageError),
}

impl fmt::Display for TailerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, source } => {
                write!(f, "failed to read '{}': {source}", path.display())
            }
            Self::Storage(source) => write!(f, "checkpoint storage error: {source}"),
        }
    }
}

impl std::error::Error for TailerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Storage(source) => Some(source),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IngestOutcome {
    pub(crate) records: u64,
    pub(crate) bytes_read: u64,
    pub(crate) parse_errors: u64,
    pub(crate) reset: bool,
}

#[derive(Debug)]
pub(crate) struct FileTailer {
    storage: Storage,
    registry: AdapterRegistry,
    checkpoints: HashMap<PathBuf, FileCheckpoint>,
    line_buf: Vec<u8>,
    batch_buf: Vec<EventRecord>,
    metrics: TailerMetrics,
    metrics_tx: watch::Sender<TailerMetrics>,
}

impl FileTailer {
    #[cfg(test)]
    pub(crate) fn new(
        storage: Storage,
        registry: AdapterRegistry,
        metrics_tx: watch::Sender<TailerMetrics>,
    ) -> Result<Self, TailerError> {
        let checkpoints = storage.load_checkpoints().map_err(TailerError::Storage)?;
        Ok(Self::with_checkpoints(
            storage,
            registry,
            checkpoints,
            metrics_tx,
        ))
    }

    pub(crate) fn with_checkpoints(
        storage: Storage,
        registry: AdapterRegistry,
        checkpoints: HashMap<PathBuf, FileCheckpoint>,
        metrics_tx: watch::Sender<TailerMetrics>,
    ) -> Self {
        Self {
            storage,
            registry,
            checkpoints,
            line_buf: Vec::with_capacity(INITIAL_LINE_BUF_CAPACITY),
            batch_buf: Vec::with_capacity(STORAGE_BATCH_SIZE),
            metrics: TailerMetrics::default(),
            metrics_tx,
        }
    }

    pub(crate) fn ingest_path<F>(
        &mut self,
        path: &Path,
        mut on_event: F,
    ) -> Result<IngestOutcome, TailerError>
    where
        F: FnMut(&Path, &ParsedEvent<'_>),
    {
        let Some(adapter) = self.registry.resolve(path) else {
            return Ok(IngestOutcome::default());
        };

        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Ok(IngestOutcome::default());
            }
            Err(source) => {
                return Err(TailerError::Io {
                    path: path.to_path_buf(),
                    source,
                });
            }
        };

        let metadata = file.metadata().map_err(|source| TailerError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if !metadata.is_file() {
            return Ok(IngestOutcome::default());
        }

        let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let (file_dev, file_ino) = file_identity(&metadata);
        let file_len = metadata.len();

        let Some((start_offset, reset)) =
            self.resolve_start_offset(&key, file_dev, file_ino, file_len)
        else {
            return Ok(IngestOutcome::default());
        };

        file.seek(SeekFrom::Start(start_offset))
            .map_err(|source| TailerError::Io {
                path: key.clone(),
                source,
            })?;
        let mut reader = BufReader::new(file);
        self.batch_buf.clear();
        let (current_offset, records, parse_errors) = read_and_parse_lines(
            &mut reader,
            &key,
            start_offset,
            file_dev,
            file_ino,
            adapter,
            &self.storage,
            &mut self.line_buf,
            &mut self.batch_buf,
            &mut on_event,
        )?;

        let bytes_read = current_offset.saturating_sub(start_offset);
        if reset
            || bytes_read > 0
            || !self.batch_buf.is_empty()
            || !self.checkpoints.contains_key(&key)
        {
            let checkpoint = FileCheckpoint {
                file_dev,
                file_ino,
                byte_offset: current_offset,
            };
            let batch = std::mem::take(&mut self.batch_buf);
            self.storage
                .persist_batch(&key, checkpoint, batch)
                .map_err(TailerError::Storage)?;
            self.checkpoints.insert(key, checkpoint);
        }

        if bytes_read > 0 || records > 0 || parse_errors > 0 {
            self.metrics.files_processed = self.metrics.files_processed.saturating_add(1);
            self.metrics.records_ingested = self.metrics.records_ingested.saturating_add(records);
            self.metrics.bytes_read = self.metrics.bytes_read.saturating_add(bytes_read);
            self.metrics.parse_errors = self.metrics.parse_errors.saturating_add(parse_errors);
            let _ = self.metrics_tx.send_replace(self.metrics);
        }

        Ok(IngestOutcome {
            records,
            bytes_read,
            parse_errors,
            reset,
        })
    }

    fn resolve_start_offset(
        &self,
        key: &Path,
        file_dev: Option<u64>,
        file_ino: Option<u64>,
        file_len: u64,
    ) -> Option<(u64, bool)> {
        let Some(prev) = self.checkpoints.get(key).copied() else {
            return Some((0, false));
        };

        if prev.file_dev != file_dev || prev.file_ino != file_ino {
            info!(path = %key.display(), "file rotation detected; resetting offset to 0");
            return Some((0, true));
        }

        if file_len < prev.byte_offset {
            info!(
                path = %key.display(),
                prev_offset = prev.byte_offset,
                file_len,
                "file truncation detected; resetting offset to 0"
            );
            return Some((0, true));
        }

        if file_len == prev.byte_offset {
            return None;
        }

        Some((prev.byte_offset, false))
    }
}

#[allow(clippy::too_many_arguments)]
fn read_and_parse_lines<F>(
    reader: &mut BufReader<File>,
    key: &Path,
    start_offset: u64,
    file_dev: Option<u64>,
    file_ino: Option<u64>,
    adapter: &dyn crate::adapter::SourceAdapter,
    storage: &Storage,
    line_buf: &mut Vec<u8>,
    batch_buf: &mut Vec<EventRecord>,
    on_event: &mut F,
) -> Result<(u64, u64, u64), TailerError>
where
    F: FnMut(&Path, &ParsedEvent<'_>),
{
    let mut current_offset = start_offset;
    let mut records = 0_u64;
    let mut parse_errors = 0_u64;

    loop {
        line_buf.clear();
        let bytes_read = reader
            .read_until(b'\n', line_buf)
            .map_err(|source| TailerError::Io {
                path: key.to_path_buf(),
                source,
            })?;
        if bytes_read == 0 {
            break;
        }

        if !line_buf.ends_with(b"\n") {
            debug!(
                path = %key.display(),
                offset = current_offset,
                partial_bytes = bytes_read,
                "deferring incomplete trailing line until newline arrives"
            );
            break;
        }

        let line_len = u64::try_from(bytes_read).unwrap_or(u64::MAX);
        current_offset = current_offset.saturating_add(line_len);

        match adapter.parse_line(line_buf) {
            Ok(Some(event)) => {
                records = records.saturating_add(1);
                on_event(key, &event);
                batch_buf.push(EventRecord::from_parsed(&event, current_offset));
                if batch_buf.len() >= STORAGE_BATCH_SIZE {
                    let checkpoint = FileCheckpoint {
                        file_dev,
                        file_ino,
                        byte_offset: current_offset,
                    };
                    let batch = std::mem::take(batch_buf);
                    storage
                        .persist_batch(key, checkpoint, batch)
                        .map_err(TailerError::Storage)?;
                }
            }
            Ok(None) => {}
            Err(err) => {
                parse_errors = parse_errors.saturating_add(1);
                warn!(
                    path = %key.display(),
                    offset = current_offset,
                    error = %err,
                    "skipping malformed log line"
                );
            }
        }
    }

    Ok((current_offset, records, parse_errors))
}

/// Recursively collects existing regular files under the given root paths.
pub(crate) fn collect_files(roots: &[PathBuf]) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack: Vec<PathBuf> = roots.to_vec();

    while let Some(path) = stack.pop() {
        let Ok(metadata) = fs::metadata(&path) else {
            continue;
        };
        if metadata.is_file() {
            files.push(path);
            continue;
        }
        if !metadata.is_dir() {
            continue;
        }

        let Ok(entries) = fs::read_dir(&path) else {
            warn!(path = %path.display(), "failed to list watched directory");
            continue;
        };
        for entry in entries.flatten() {
            stack.push(entry.path());
        }
    }

    files
}

#[cfg(unix)]
fn file_identity(metadata: &fs::Metadata) -> (Option<u64>, Option<u64>) {
    use std::os::unix::fs::MetadataExt;
    (Some(metadata.dev()), Some(metadata.ino()))
}

#[cfg(not(unix))]
fn file_identity(_metadata: &fs::Metadata) -> (Option<u64>, Option<u64>) {
    (None, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "token-trail-{label}-{}-{nanos}",
                std::process::id()
            ));
            fs::create_dir_all(&path).expect("temp dir should be created");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn new_tailer(storage: Storage) -> FileTailer {
        let (metrics_tx, _metrics_rx) = watch::channel(TailerMetrics::default());
        FileTailer::new(storage, AdapterRegistry::with_defaults(), metrics_tx)
            .expect("tailer should initialize")
    }

    fn ingest_tools(
        tailer: &mut FileTailer,
        path: &Path,
        tools: &mut Vec<String>,
    ) -> IngestOutcome {
        tailer
            .ingest_path(path, |_, ev| {
                tools.push(ev.tool.as_deref().unwrap_or("").to_owned());
            })
            .unwrap()
    }

    #[test]
    fn tails_growing_file_incrementally_across_calls() {
        let dir = TempDir::new("tail-grow");
        let log_path = dir.path.join("agent.jsonl");
        let line1 = br#"{"tool":"read_file","duration_ms":10}"#;
        let line2 = br#"{"tool":"edit_file","duration_ms":20}"#;

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(line1).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);
        let mut tools = Vec::new();

        let out1 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert_eq!(out1.records, 1);
        assert_eq!(out1.bytes_read, (line1.len() + 1) as u64);
        assert_eq!(tools, vec!["read_file"]);

        // Second call with no changes should be a no-op.
        let out_noop = tailer.ingest_path(&log_path, |_, _| {}).unwrap();
        assert_eq!(out_noop, IngestOutcome::default());

        // Append a second line and verify only the new bytes are read.
        {
            let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
            f.write_all(line2).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let out2 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert_eq!(out2.records, 1);
        assert_eq!(out2.bytes_read, (line2.len() + 1) as u64);
        assert_eq!(tools, vec!["read_file", "edit_file"]);
    }

    #[test]
    fn holds_checkpoint_before_incomplete_trailing_line() {
        let dir = TempDir::new("tail-partial");
        let log_path = dir.path.join("agent.jsonl");
        let complete = br#"{"tool":"read_file"}"#;
        let partial_prefix = br#"{"tool":"run_co"#;
        let partial_suffix = br#"mmand"}"#;

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(complete).unwrap();
            f.write_all(b"\n").unwrap();
            f.write_all(partial_prefix).unwrap();
        }

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);
        let mut tools = Vec::new();

        let out1 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert_eq!(out1.records, 1);
        assert_eq!(out1.bytes_read, (complete.len() + 1) as u64);
        assert_eq!(tools, vec!["read_file"]);

        // Finish writing the partial line with trailing newline.
        {
            let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
            f.write_all(partial_suffix).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let out2 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert_eq!(out2.records, 1);
        assert_eq!(
            out2.bytes_read,
            (partial_prefix.len() + partial_suffix.len() + 1) as u64
        );
        assert_eq!(tools, vec!["read_file", "run_command"]);
    }

    #[test]
    fn resets_offset_on_truncation() {
        let dir = TempDir::new("tail-truncate");
        let log_path = dir.path.join("agent.jsonl");

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"first","message":"padding-padding-padding"}"#)
                .unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);
        let out1 = tailer.ingest_path(&log_path, |_, _| {}).unwrap();
        assert_eq!(out1.records, 1);

        // Truncate file to a shorter line.
        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"after"}"#).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let mut tools = Vec::new();
        let out2 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert!(out2.reset);
        assert_eq!(out2.records, 1);
        assert_eq!(tools, vec!["after"]);
    }

    #[cfg(unix)]
    #[test]
    fn resets_offset_on_rename_and_recreate_rotation() {
        let dir = TempDir::new("tail-rotate");
        let log_path = dir.path.join("agent.jsonl");
        let rotated_path = dir.path.join("agent.jsonl.1");

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"old"}"#).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);
        let out1 = tailer.ingest_path(&log_path, |_, _| {}).unwrap();
        assert_eq!(out1.records, 1);

        // Rename old file and recreate a LONGER file at the same path so inode
        // change (not length truncation) triggers rotation detection.
        fs::rename(&log_path, &rotated_path).unwrap();
        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"rotated","message":"longer-than-previous-file"}"#)
                .unwrap();
            f.write_all(b"\n").unwrap();
        }

        let mut tools = Vec::new();
        let out2 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert!(out2.reset);
        assert_eq!(out2.records, 1);
        assert_eq!(tools, vec!["rotated"]);
    }

    #[test]
    fn persists_checkpoints_across_tailer_restart() {
        let dir = TempDir::new("tail-restart");
        let db_path = dir.path.join("state.duckdb");
        let log_path = dir.path.join("agent.jsonl");

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(br#"{"tool":"first"}"#).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let db_str = db_path.to_str().unwrap();
        {
            let storage = Storage::open(db_str).unwrap();
            let mut tailer = new_tailer(storage.clone());
            let out = tailer.ingest_path(&log_path, |_, _| {}).unwrap();
            assert_eq!(out.records, 1);
            drop(tailer);
            storage.shutdown_blocking();
        }

        // Append a second line while the tailer is down, then reopen Storage + FileTailer.
        {
            let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
            f.write_all(br#"{"tool":"second"}"#).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(db_str).unwrap();
        let mut tailer = new_tailer(storage);
        let mut tools = Vec::new();
        let out2 = ingest_tools(&mut tailer, &log_path, &mut tools);
        assert_eq!(out2.records, 1);
        assert!(!out2.reset);
        assert_eq!(tools, vec!["second"]);
    }

    #[test]
    fn skips_corrupt_line_and_continues_ingesting_subsequent_lines() {
        let dir = TempDir::new("tail-corrupt");
        let log_path = dir.path.join("agent.ndjson");

        {
            let mut f = File::create(&log_path).unwrap();
            f.write_all(b"{corrupt\n").unwrap();
            f.write_all(br#"{"tool":"valid"}"#).unwrap();
            f.write_all(b"\n").unwrap();
        }

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);
        let mut tools = Vec::new();
        let out = ingest_tools(&mut tailer, &log_path, &mut tools);

        assert_eq!(out.parse_errors, 1);
        assert_eq!(out.records, 1);
        assert_eq!(tools, vec!["valid"]);
    }

    #[test]
    fn ignores_unsupported_extensions_and_missing_files() {
        let dir = TempDir::new("tail-ignore");
        let txt_path = dir.path.join("notes.txt");
        fs::write(&txt_path, "hello\n").unwrap();
        let missing_jsonl = dir.path.join("missing.jsonl");

        let storage = Storage::open(":memory:").unwrap();
        let mut tailer = new_tailer(storage);

        assert_eq!(
            tailer.ingest_path(&txt_path, |_, _| {}).unwrap(),
            IngestOutcome::default()
        );
        assert_eq!(
            tailer.ingest_path(&missing_jsonl, |_, _| {}).unwrap(),
            IngestOutcome::default()
        );
    }
}
