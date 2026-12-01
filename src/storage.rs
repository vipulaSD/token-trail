use duckdb::Connection;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
}

impl Storage {
    pub fn open(path: &str) -> Result<Self, String> {
        let conn = if path == ":memory:" {
            Connection::open_in_memory()
        } else {
            if let Some(parent) = Path::new(path)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
            {
                fs::create_dir_all(parent).map_err(|err| {
                    format!(
                        "failed to create db directory '{}': {err}",
                        parent.display()
                    )
                })?;
            }
            Connection::open(path)
        }
        .map_err(|err| format!("failed to open duckdb at '{path}': {err}"))?;

        let storage = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        let _ = storage.duckdb_version()?;
        Ok(storage)
    }

    pub fn duckdb_version(&self) -> Result<String, String> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| "duckdb connection mutex poisoned".to_owned())?;
        guard
            .query_row("SELECT version()", [], |row| row.get::<_, String>(0))
            .map_err(|err| format!("failed to query duckdb version: {err}"))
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
        assert!(!version.trim().is_empty());
    }
}
