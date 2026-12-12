use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::fmt;
use std::path::PathBuf;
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
    pub(crate) fn start(paths: &[PathBuf]) -> Result<Self, WatcherError> {
        if paths.is_empty() {
            info!(
                "no watch paths configured; set TOKEN_TRAIL_WATCH_PATHS to enable passive observation"
            );
            return Ok(Self {
                _watcher: None,
                active_paths: Vec::new(),
            });
        }

        let mut watcher =
            notify::recommended_watcher(|res: Result<Event, notify::Error>| match res {
                Ok(event) => debug!(kind = ?event.kind, paths = ?event.paths, "filesystem event"),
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

    pub(crate) fn active_count(&self) -> usize {
        self.active_paths.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn empty_paths_returns_zero_active() {
        let watcher = PassiveWatcher::start(&[]).expect("empty watcher should succeed");
        assert_eq!(watcher.active_count(), 0);
    }

    #[test]
    fn missing_path_is_skipped_cleanly() {
        let missing = PathBuf::from("/nonexistent-token-trail-watch-path-12345");
        let watcher = PassiveWatcher::start(&[missing]).expect("missing path should not fail");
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

        let watcher = PassiveWatcher::start(std::slice::from_ref(&dir))
            .expect("existing directory should be watched");
        assert_eq!(watcher.active_count(), 1);

        drop(watcher);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
