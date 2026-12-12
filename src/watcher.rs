use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::fmt;
use std::path::PathBuf;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

#[derive(Debug)]
pub(crate) enum WatcherError {
    Init(notify::Error),
    Watch {
        path: PathBuf,
        source: notify::Error,
    },
}

impl fmt::Display for WatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Init(source) => write!(f, "failed to initialize filesystem watcher: {source}"),
            Self::Watch { path, source } => {
                write!(f, "failed to watch '{}': {source}", path.display())
            }
        }
    }
}

impl std::error::Error for WatcherError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Init(source) | Self::Watch { source, .. } => Some(source),
        }
    }
}

pub(crate) struct PassiveWatcher {
    _watcher: Option<RecommendedWatcher>,
    active_paths: Vec<PathBuf>,
}

impl PassiveWatcher {
    pub(crate) fn start(
        paths: &[PathBuf],
        event_tx: mpsc::Sender<PathBuf>,
        dropped_tx: watch::Sender<u64>,
    ) -> Result<Self, WatcherError> {
        if paths.is_empty() {
            info!(
                "no watch paths configured; set TOKEN_TRAIL_WATCH_PATHS to enable passive observation"
            );
            return Ok(Self {
                _watcher: None,
                active_paths: Vec::new(),
            });
        }

        let mut dropped_events = 0_u64;
        let mut watcher =
            notify::recommended_watcher(move |res: Result<Event, notify::Error>| match res {
                Ok(event) => forward_event(event, &event_tx, &mut dropped_events, &dropped_tx),
                Err(err) => warn!(error = %err, "filesystem watcher error"),
            })
            .map_err(WatcherError::Init)?;

        let mut active_paths = Vec::new();
        for path in paths {
            if !path.exists() {
                warn!(path = %path.display(), "watch path does not exist; skipping");
                continue;
            }
            watcher
                .watch(path, RecursiveMode::Recursive)
                .map_err(|source| WatcherError::Watch {
                    path: path.clone(),
                    source,
                })?;
            info!(path = %path.display(), "watching path passively");
            active_paths.push(path.clone());
        }

        Ok(Self {
            _watcher: Some(watcher),
            active_paths,
        })
    }

    pub(crate) fn active_paths(&self) -> &[PathBuf] {
        &self.active_paths
    }

    pub(crate) fn active_count(&self) -> usize {
        self.active_paths.len()
    }
}

fn is_relevant_event(kind: EventKind) -> bool {
    matches!(
        kind,
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Any
    )
}

fn forward_event(
    event: Event,
    event_tx: &mpsc::Sender<PathBuf>,
    dropped_events: &mut u64,
    dropped_tx: &watch::Sender<u64>,
) {
    if !is_relevant_event(event.kind) {
        return;
    }

    debug!(kind = ?event.kind, paths = ?event.paths, "forwarding filesystem event");
    for path in event.paths {
        match event_tx.try_send(path) {
            Ok(()) => {}
            Err(TrySendError::Full(dropped_path)) => {
                *dropped_events = dropped_events.saturating_add(1);
                let _ = dropped_tx.send_replace(*dropped_events);
                warn!(
                    path = %dropped_path.display(),
                    "ingestion raw event channel full; dropping filesystem event"
                );
            }
            Err(TrySendError::Closed(_)) => {
                debug!("ingestion raw event channel closed; stopping event forwarding");
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use notify::event::{AccessKind, CreateKind, ModifyKind, RemoveKind};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn empty_paths_returns_zero_active() {
        let (tx, _rx) = mpsc::channel(8);
        let (dropped_tx, _dropped_rx) = watch::channel(0_u64);
        let watcher =
            PassiveWatcher::start(&[], tx, dropped_tx).expect("empty watcher should succeed");
        assert_eq!(watcher.active_count(), 0);
        assert_eq!(watcher.active_paths(), &[] as &[PathBuf]);
    }

    #[test]
    fn missing_path_is_skipped_cleanly() {
        let missing = PathBuf::from("/nonexistent-token-trail-watch-path-12345");
        let (tx, _rx) = mpsc::channel(8);
        let (dropped_tx, _dropped_rx) = watch::channel(0_u64);
        let watcher = PassiveWatcher::start(&[missing], tx, dropped_tx)
            .expect("missing path should not fail");
        assert_eq!(watcher.active_count(), 0);
    }

    #[test]
    fn existing_directory_is_watched() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("token-trail-watch-test-{nanos}"));
        std::fs::create_dir_all(&dir).expect("temp dir should be created");

        let (tx, _rx) = mpsc::channel(8);
        let (dropped_tx, _dropped_rx) = watch::channel(0_u64);
        let watcher = PassiveWatcher::start(std::slice::from_ref(&dir), tx, dropped_tx)
            .expect("existing directory should be watched");
        assert_eq!(watcher.active_count(), 1);
        assert_eq!(watcher.active_paths(), std::slice::from_ref(&dir));

        drop(watcher);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn filters_create_and_modify_events_only() {
        assert!(is_relevant_event(EventKind::Create(CreateKind::File)));
        assert!(is_relevant_event(EventKind::Modify(ModifyKind::Any)));
        assert!(is_relevant_event(EventKind::Any));
        assert!(!is_relevant_event(EventKind::Access(AccessKind::Any)));
        assert!(!is_relevant_event(EventKind::Remove(RemoveKind::File)));
        assert!(!is_relevant_event(EventKind::Other));
    }

    #[test]
    fn records_dropped_event_when_channel_is_full() {
        let (tx, _rx) = mpsc::channel(1);
        let (dropped_tx, dropped_rx) = watch::channel(0_u64);
        let mut dropped_events = 0_u64;

        forward_event(
            Event::new(EventKind::Create(CreateKind::File)).add_path(PathBuf::from("/tmp/1.jsonl")),
            &tx,
            &mut dropped_events,
            &dropped_tx,
        );
        forward_event(
            Event::new(EventKind::Modify(ModifyKind::Any)).add_path(PathBuf::from("/tmp/2.jsonl")),
            &tx,
            &mut dropped_events,
            &dropped_tx,
        );

        assert_eq!(*dropped_rx.borrow(), 1);
    }
}
