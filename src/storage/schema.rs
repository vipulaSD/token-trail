use duckdb::Connection;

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
