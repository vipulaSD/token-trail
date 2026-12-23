use duckdb::Connection;
use duckdb::types::{TimeUnit, Value};
use serde::Serialize;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Time-windowed aggregate summary across ingested events, tools, and tokens.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct SummaryReport {
    pub(crate) window_secs: u64,
    pub(crate) total_events: u64,
    pub(crate) total_sessions: u64,
    pub(crate) total_tool_invocations: u64,
    pub(crate) error_count: u64,
    pub(crate) error_rate: f64,
    pub(crate) total_input_tokens: u64,
    pub(crate) total_output_tokens: u64,
    pub(crate) latency_p50_ms: Option<f64>,
    pub(crate) latency_p95_ms: Option<f64>,
    pub(crate) tools: Vec<ToolSummary>,
}

/// Per-tool frequency, error rate, and latency percentiles within a window.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct ToolSummary {
    pub(crate) tool: String,
    pub(crate) invocations: u64,
    pub(crate) error_count: u64,
    pub(crate) error_rate: f64,
    pub(crate) p50_latency_ms: Option<f64>,
    pub(crate) p95_latency_ms: Option<f64>,
}

pub(crate) fn query_summary(
    conn: &Connection,
    window_secs: u64,
) -> Result<SummaryReport, duckdb::Error> {
    let cutoff = window_cutoff(window_secs);

    let (total_events, total_sessions, event_errors) = conn.query_row(
        "SELECT
            COUNT(*),
            COUNT(DISTINCT session_id),
            COALESCE(SUM(CASE
                WHEN lower(status) IN ('error', 'failed', 'failure')
                  OR lower(level) IN ('error', 'fatal')
                THEN 1 ELSE 0
            END), 0)
         FROM events
         WHERE ingested_at >= ?1",
        duckdb::params![cutoff.clone()],
        |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, u64>(1)?,
                r.get::<_, u64>(2)?,
            ))
        },
    )?;

    let (total_tool_invocations, tool_errors) = conn.query_row(
        "SELECT
            COUNT(*),
            COALESCE(SUM(CASE
                WHEN lower(status) IN ('error', 'failed', 'failure')
                  OR (exit_code IS NOT NULL AND exit_code != 0)
                THEN 1 ELSE 0
            END), 0)
         FROM tool_invocations
         WHERE ingested_at >= ?1",
        duckdb::params![cutoff.clone()],
        |r| Ok((r.get::<_, u64>(0)?, r.get::<_, u64>(1)?)),
    )?;

    let (total_input_tokens, total_output_tokens, latency_p50_ms, latency_p95_ms) = conn
        .query_row(
            "SELECT
                CAST(COALESCE(SUM(input_tokens), 0) AS UBIGINT),
                CAST(COALESCE(SUM(output_tokens), 0) AS UBIGINT),
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY duration_ms),
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms)
             FROM token_metrics
             WHERE ingested_at >= ?1",
            duckdb::params![cutoff.clone()],
            |r| {
                Ok((
                    r.get::<_, u64>(0)?,
                    r.get::<_, u64>(1)?,
                    r.get::<_, Option<f64>>(2)?,
                    r.get::<_, Option<f64>>(3)?,
                ))
            },
        )?;

    let tools = query_tool_summaries(conn, &cutoff)?;
    let error_count = event_errors.max(tool_errors);

    Ok(SummaryReport {
        window_secs,
        total_events,
        total_sessions,
        total_tool_invocations,
        error_count,
        error_rate: error_rate(error_count, total_events),
        total_input_tokens,
        total_output_tokens,
        latency_p50_ms,
        latency_p95_ms,
        tools,
    })
}

fn query_tool_summaries(
    conn: &Connection,
    cutoff: &Value,
) -> Result<Vec<ToolSummary>, duckdb::Error> {
    let mut stmt = conn.prepare(
        "SELECT
            tool,
            COUNT(*) AS invocations,
            COALESCE(SUM(CASE
                WHEN lower(status) IN ('error', 'failed', 'failure')
                  OR (exit_code IS NOT NULL AND exit_code != 0)
                THEN 1 ELSE 0
            END), 0) AS error_count,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY duration_ms),
            PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms)
         FROM tool_invocations
         WHERE ingested_at >= ?1
         GROUP BY tool
         ORDER BY invocations DESC, tool ASC",
    )?;

    let rows = stmt.query_map(duckdb::params![cutoff.clone()], |r| {
        let tool: String = r.get(0)?;
        let invocations: u64 = r.get(1)?;
        let error_count: u64 = r.get(2)?;
        let p50_latency_ms: Option<f64> = r.get(3)?;
        let p95_latency_ms: Option<f64> = r.get(4)?;
        Ok(ToolSummary {
            tool,
            invocations,
            error_count,
            error_rate: error_rate(error_count, invocations),
            p50_latency_ms,
            p95_latency_ms,
        })
    })?;

    let mut tools = Vec::new();
    for row in rows {
        tools.push(row?);
    }
    Ok(tools)
}

fn window_cutoff(window_secs: u64) -> Value {
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(window_secs))
        .unwrap_or(UNIX_EPOCH);
    let micros = cutoff
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    Value::Timestamp(TimeUnit::Microsecond, micros)
}

#[allow(clippy::cast_precision_loss)]
fn error_rate(errors: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        errors as f64 / total as f64
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::{EventRecord, FileCheckpoint, Storage};
    use std::path::Path;

    fn make_event(
        file_offset: u64,
        session_id: &str,
        tool: &str,
        status: &str,
        duration_ms: u64,
        exit_code: i32,
        tokens: (u64, u64),
    ) -> EventRecord {
        EventRecord {
            file_offset,
            timestamp: None,
            session_id: Some(session_id.to_owned()),
            event_type: Some("tool_call".to_owned()),
            level: Some("info".to_owned()),
            tool: Some(tool.to_owned()),
            status: Some(status.to_owned()),
            message: Some(format!("msg-{file_offset}")),
            duration_ms: Some(duration_ms),
            input_tokens: Some(tokens.0),
            output_tokens: Some(tokens.1),
            exit_code: Some(exit_code),
        }
    }

    #[tokio::test]
    async fn summary_handles_empty_window() {
        let storage = Storage::open(":memory:").unwrap();
        let summary = storage.summary_async(3600).await.unwrap();
        assert_eq!(summary.total_events, 0);
        assert_eq!(summary.total_sessions, 0);
        assert_eq!(summary.total_tool_invocations, 0);
        assert_eq!(summary.error_count, 0);
        assert!((summary.error_rate - 0.0).abs() < f64::EPSILON);
        assert_eq!(summary.latency_p50_ms, None);
        assert_eq!(summary.latency_p95_ms, None);
        assert_eq!(summary.tools, []);
        storage.shutdown().await;
    }

    #[tokio::test]
    async fn summary_aggregates_tools_percentiles_errors_and_tokens() {
        let storage = Storage::open(":memory:").unwrap();
        let cp = FileCheckpoint {
            file_dev: None,
            file_ino: None,
            byte_offset: 100,
        };
        let events = vec![
            make_event(10, "s1", "rg", "ok", 10, 0, (100, 20)),
            make_event(20, "s1", "rg", "ok", 50, 0, (50, 10)),
            make_event(30, "s2", "rg", "ok", 100, 1, (0, 0)),
            make_event(40, "s2", "edit", "error", 200, 0, (25, 5)),
        ];
        tokio::task::spawn_blocking({
            let storage = storage.clone();
            move || storage.persist_batch(Path::new("/tmp/a.jsonl"), cp, events)
        })
        .await
        .unwrap()
        .unwrap();

        let summary = storage.summary_async(3600).await.unwrap();
        assert_eq!(summary.total_events, 4);
        assert_eq!(summary.total_sessions, 2);
        assert_eq!(summary.total_tool_invocations, 4);
        assert_eq!(summary.error_count, 2);
        assert!((summary.error_rate - 0.5).abs() < f64::EPSILON);
        assert_eq!(summary.total_input_tokens, 175);
        assert_eq!(summary.total_output_tokens, 35);
        assert!(summary.latency_p50_ms.is_some());
        assert!(summary.latency_p95_ms.is_some());

        assert_eq!(summary.tools.len(), 2);
        assert_eq!(summary.tools[0].tool, "rg");
        assert_eq!(summary.tools[0].invocations, 3);
        assert_eq!(summary.tools[0].error_count, 1);
        assert_eq!(summary.tools[1].tool, "edit");
        assert_eq!(summary.tools[1].invocations, 1);
        assert_eq!(summary.tools[1].error_count, 1);
        storage.shutdown().await;
    }
}
