use super::{FileCheckpoint, save_checkpoint_on_conn};
use crate::adapter::ParsedEvent;
use duckdb::Connection;
use duckdb::types::{TimeUnit, Value};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// Owned event record queued for batch persistence into `DuckDB`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EventRecord {
    pub(crate) file_offset: u64,
    pub(crate) timestamp: Option<String>,
    pub(crate) session_id: Option<String>,
    pub(crate) event_type: Option<String>,
    pub(crate) level: Option<String>,
    pub(crate) tool: Option<String>,
    pub(crate) status: Option<String>,
    pub(crate) message: Option<String>,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) exit_code: Option<i32>,
}

impl EventRecord {
    pub(crate) fn from_parsed(event: &ParsedEvent<'_>, file_offset: u64) -> Self {
        Self {
            file_offset,
            timestamp: event.timestamp.as_deref().map(str::to_owned),
            session_id: event.session_id.as_deref().map(str::to_owned),
            event_type: event.event_type.as_deref().map(str::to_owned),
            level: event.level.as_deref().map(str::to_owned),
            tool: event.tool.as_deref().map(str::to_owned),
            status: event.status.as_deref().map(str::to_owned),
            message: event.message.as_deref().map(str::to_owned),
            duration_ms: event.duration_ms,
            input_tokens: event.input_tokens,
            output_tokens: event.output_tokens,
            exit_code: event.exit_code,
        }
    }

    fn has_metrics(&self) -> bool {
        self.duration_ms.is_some() || self.input_tokens.is_some() || self.output_tokens.is_some()
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TableCounts {
    pub(crate) sessions: u64,
    pub(crate) events: u64,
    pub(crate) tool_invocations: u64,
    pub(crate) token_metrics: u64,
}

#[derive(Default)]
struct SessionRollup {
    event_count: u64,
    input_tokens: u64,
    output_tokens: u64,
}

/// Initializes normalized analytical tables and secondary query indexes in `DuckDB`.
pub(crate) fn init_schema(conn: &Connection) -> Result<(), duckdb::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
            path VARCHAR PRIMARY KEY,
            file_dev UBIGINT,
            file_ino UBIGINT,
            byte_offset UBIGINT NOT NULL,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS sessions (
            session_id VARCHAR PRIMARY KEY,
            source_path VARCHAR NOT NULL,
            first_seen_at TIMESTAMP NOT NULL,
            last_seen_at TIMESTAMP NOT NULL,
            event_count UBIGINT NOT NULL DEFAULT 0,
            total_input_tokens UBIGINT NOT NULL DEFAULT 0,
            total_output_tokens UBIGINT NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS events (
            event_id UBIGINT PRIMARY KEY,
            source_path VARCHAR NOT NULL,
            file_offset UBIGINT NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            event_ts VARCHAR,
            session_id VARCHAR,
            event_type VARCHAR,
            level VARCHAR,
            status VARCHAR,
            message VARCHAR
        );

        CREATE TABLE IF NOT EXISTS tool_invocations (
            event_id UBIGINT PRIMARY KEY,
            ingested_at TIMESTAMP NOT NULL,
            session_id VARCHAR,
            tool VARCHAR NOT NULL,
            status VARCHAR,
            duration_ms UBIGINT,
            exit_code INTEGER
        );

        CREATE TABLE IF NOT EXISTS token_metrics (
            event_id UBIGINT PRIMARY KEY,
            ingested_at TIMESTAMP NOT NULL,
            session_id VARCHAR,
            tool VARCHAR,
            duration_ms UBIGINT,
            input_tokens UBIGINT,
            output_tokens UBIGINT
        );

        CREATE INDEX IF NOT EXISTS idx_events_ingested_at
            ON events (ingested_at);
        CREATE INDEX IF NOT EXISTS idx_events_session_id
            ON events (session_id);
        CREATE INDEX IF NOT EXISTS idx_tool_invocations_tool_ts
            ON tool_invocations (tool, ingested_at);
        CREATE INDEX IF NOT EXISTS idx_token_metrics_ts
            ON token_metrics (ingested_at);",
    )
}

pub(crate) fn load_next_event_id(conn: &Connection) -> Result<u64, duckdb::Error> {
    conn.query_row(
        "SELECT COALESCE(MAX(event_id), 0) + 1 FROM events",
        [],
        |r| r.get::<_, u64>(0),
    )
}

pub(crate) fn persist_batch_on_conn(
    conn: &Connection,
    path: &str,
    checkpoint: FileCheckpoint,
    events: &[EventRecord],
    next_event_id: &mut u64,
) -> Result<(), duckdb::Error> {
    conn.execute_batch("BEGIN TRANSACTION")?;

    let result = persist_batch_inner(conn, path, checkpoint, events, *next_event_id);
    match result {
        Ok(updated_next_id) => {
            conn.execute_batch("COMMIT")?;
            *next_event_id = updated_next_id;
            Ok(())
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(err)
        }
    }
}

fn persist_batch_inner(
    conn: &Connection,
    path: &str,
    checkpoint: FileCheckpoint,
    events: &[EventRecord],
    start_event_id: u64,
) -> Result<u64, duckdb::Error> {
    let mut next_id = start_event_id;

    if !events.is_empty() {
        let ingested_at = now_timestamp();
        let mut sessions: HashMap<&str, SessionRollup> = HashMap::new();

        {
            let mut events_app = conn.appender("events")?;
            let mut tools_app = conn.appender("tool_invocations")?;
            let mut metrics_app = conn.appender("token_metrics")?;

            for event in events {
                let event_id = next_id;
                next_id = next_id.saturating_add(1);

                events_app.append_row(duckdb::params![
                    event_id,
                    path,
                    event.file_offset,
                    ingested_at.clone(),
                    event.timestamp.as_deref(),
                    event.session_id.as_deref(),
                    event.event_type.as_deref(),
                    event.level.as_deref(),
                    event.status.as_deref(),
                    event.message.as_deref(),
                ])?;

                if let Some(tool) = event.tool.as_deref() {
                    tools_app.append_row(duckdb::params![
                        event_id,
                        ingested_at.clone(),
                        event.session_id.as_deref(),
                        tool,
                        event.status.as_deref(),
                        event.duration_ms,
                        event.exit_code,
                    ])?;
                }

                if event.has_metrics() {
                    metrics_app.append_row(duckdb::params![
                        event_id,
                        ingested_at.clone(),
                        event.session_id.as_deref(),
                        event.tool.as_deref(),
                        event.duration_ms,
                        event.input_tokens,
                        event.output_tokens,
                    ])?;
                }

                if let Some(session_id) = event.session_id.as_deref() {
                    let rollup = sessions.entry(session_id).or_default();
                    rollup.event_count = rollup.event_count.saturating_add(1);
                    rollup.input_tokens = rollup
                        .input_tokens
                        .saturating_add(event.input_tokens.unwrap_or(0));
                    rollup.output_tokens = rollup
                        .output_tokens
                        .saturating_add(event.output_tokens.unwrap_or(0));
                }
            }

            events_app.flush()?;
            tools_app.flush()?;
            metrics_app.flush()?;
        }

        if !sessions.is_empty() {
            let mut stmt = conn.prepare(
                "INSERT INTO sessions (
                    session_id,
                    source_path,
                    first_seen_at,
                    last_seen_at,
                    event_count,
                    total_input_tokens,
                    total_output_tokens
                 )
                 VALUES (?1, ?2, ?3, ?3, ?4, ?5, ?6)
                 ON CONFLICT (session_id) DO UPDATE SET
                     last_seen_at = excluded.last_seen_at,
                     event_count = sessions.event_count + excluded.event_count,
                     total_input_tokens = sessions.total_input_tokens + excluded.total_input_tokens,
                     total_output_tokens = sessions.total_output_tokens + excluded.total_output_tokens",
            )?;

            for (session_id, rollup) in sessions {
                stmt.execute(duckdb::params![
                    session_id,
                    path,
                    ingested_at.clone(),
                    rollup.event_count,
                    rollup.input_tokens,
                    rollup.output_tokens,
                ])?;
            }
        }
    }

    save_checkpoint_on_conn(conn, path, checkpoint)?;
    Ok(next_id)
}

#[cfg(test)]
pub(crate) fn query_table_counts(conn: &Connection) -> Result<TableCounts, duckdb::Error> {
    let sessions = conn.query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))?;
    let events = conn.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
    let tool_invocations =
        conn.query_row("SELECT COUNT(*) FROM tool_invocations", [], |r| r.get(0))?;
    let token_metrics = conn.query_row("SELECT COUNT(*) FROM token_metrics", [], |r| r.get(0))?;
    Ok(TableCounts {
        sessions,
        events,
        tool_invocations,
        token_metrics,
    })
}

fn now_timestamp() -> Value {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    Value::Timestamp(TimeUnit::Microsecond, micros)
}
