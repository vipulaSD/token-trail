use duckdb::Connection;
use serde::Serialize;

const SESSION_SELECT_COLS: &str = "
    session_id, source_path,
    strftime(first_seen_at, '%Y-%m-%dT%H:%M:%S.%fZ'),
    strftime(last_seen_at, '%Y-%m-%dT%H:%M:%S.%fZ'),
    event_count, total_input_tokens, total_output_tokens
FROM sessions";

const EVENT_SELECT_COLS: &str = "
    e.event_id, e.source_path, e.file_offset,
    strftime(e.ingested_at, '%Y-%m-%dT%H:%M:%S.%fZ'),
    e.event_ts, e.session_id, e.event_type, e.level, e.status,
    t.tool, t.duration_ms, t.exit_code,
    m.input_tokens, m.output_tokens, e.message
FROM events e
LEFT JOIN tool_invocations t ON t.event_id = e.event_id
LEFT JOIN token_metrics m ON m.event_id = e.event_id";

/// Session rollup returned by the session listing and detail endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SessionSummary {
    pub(crate) session_id: String,
    pub(crate) source_path: String,
    pub(crate) first_seen_at: String,
    pub(crate) last_seen_at: String,
    pub(crate) event_count: u64,
    pub(crate) total_input_tokens: u64,
    pub(crate) total_output_tokens: u64,
}

/// Detailed event payload combining normalized event, tool, and metric fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct EventDetail {
    pub(crate) event_id: u64,
    pub(crate) source_path: String,
    pub(crate) file_offset: u64,
    pub(crate) ingested_at: String,
    pub(crate) event_ts: Option<String>,
    pub(crate) session_id: Option<String>,
    pub(crate) event_type: Option<String>,
    pub(crate) level: Option<String>,
    pub(crate) status: Option<String>,
    pub(crate) tool: Option<String>,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) exit_code: Option<i32>,
    pub(crate) input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) message: Option<String>,
}

/// Session metadata paired with a bounded slice of its events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SessionDetail {
    pub(crate) session: SessionSummary,
    pub(crate) events: Vec<EventDetail>,
}

/// Target event together with surrounding events from the same source file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct EventContext {
    pub(crate) target_event_id: u64,
    pub(crate) events: Vec<EventDetail>,
}

pub(crate) fn query_sessions(
    conn: &Connection,
    limit: u64,
    offset: u64,
) -> Result<Vec<SessionSummary>, duckdb::Error> {
    let sql = format!(
        "SELECT {SESSION_SELECT_COLS} ORDER BY last_seen_at DESC, session_id ASC LIMIT ?1 OFFSET ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    stmt.query_map(duckdb::params![limit, offset], map_session_row)?
        .collect()
}

pub(crate) fn query_session_detail(
    conn: &Connection,
    session_id: &str,
    limit: u64,
    offset: u64,
) -> Result<Option<SessionDetail>, duckdb::Error> {
    let session_sql = format!("SELECT {SESSION_SELECT_COLS} WHERE session_id = ?1");
    let session = match conn.query_row(&session_sql, duckdb::params![session_id], map_session_row) {
        Ok(session) => session,
        Err(duckdb::Error::QueryReturnedNoRows) => return Ok(None),
        Err(err) => return Err(err),
    };

    let sql = format!(
        "SELECT {EVENT_SELECT_COLS} WHERE e.session_id = ?1 ORDER BY e.event_id ASC LIMIT ?2 OFFSET ?3"
    );
    let mut stmt = conn.prepare(&sql)?;
    let events = stmt
        .query_map(duckdb::params![session_id, limit, offset], map_event_row)?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Some(SessionDetail { session, events }))
}

pub(crate) fn query_event_context(
    conn: &Connection,
    event_id: u64,
    context_lines: u64,
) -> Result<Option<EventContext>, duckdb::Error> {
    let source_path: String = match conn.query_row(
        "SELECT source_path FROM events WHERE event_id = ?1",
        duckdb::params![event_id],
        |r| r.get(0),
    ) {
        Ok(path) => path,
        Err(duckdb::Error::QueryReturnedNoRows) => return Ok(None),
        Err(err) => return Err(err),
    };

    let before_sql = format!(
        "SELECT {EVENT_SELECT_COLS} WHERE e.source_path = ?1 AND e.event_id < ?2 ORDER BY e.event_id DESC LIMIT ?3"
    );
    let mut before_stmt = conn.prepare(&before_sql)?;
    let mut events = before_stmt
        .query_map(
            duckdb::params![source_path.as_str(), event_id, context_lines],
            map_event_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    events.reverse();

    let target_sql = format!("SELECT {EVENT_SELECT_COLS} WHERE e.event_id = ?1");
    events.push(conn.query_row(&target_sql, duckdb::params![event_id], map_event_row)?);

    let after_sql = format!(
        "SELECT {EVENT_SELECT_COLS} WHERE e.source_path = ?1 AND e.event_id > ?2 ORDER BY e.event_id ASC LIMIT ?3"
    );
    let mut after_stmt = conn.prepare(&after_sql)?;
    for row in after_stmt.query_map(
        duckdb::params![source_path.as_str(), event_id, context_lines],
        map_event_row,
    )? {
        events.push(row?);
    }

    Ok(Some(EventContext {
        target_event_id: event_id,
        events,
    }))
}

fn map_session_row(row: &duckdb::Row<'_>) -> Result<SessionSummary, duckdb::Error> {
    Ok(SessionSummary {
        session_id: row.get(0)?,
        source_path: row.get(1)?,
        first_seen_at: row.get(2)?,
        last_seen_at: row.get(3)?,
        event_count: row.get(4)?,
        total_input_tokens: row.get(5)?,
        total_output_tokens: row.get(6)?,
    })
}

fn map_event_row(row: &duckdb::Row<'_>) -> Result<EventDetail, duckdb::Error> {
    Ok(EventDetail {
        event_id: row.get(0)?,
        source_path: row.get(1)?,
        file_offset: row.get(2)?,
        ingested_at: row.get(3)?,
        event_ts: row.get(4)?,
        session_id: row.get(5)?,
        event_type: row.get(6)?,
        level: row.get(7)?,
        status: row.get(8)?,
        tool: row.get(9)?,
        duration_ms: row.get(10)?,
        exit_code: row.get(11)?,
        input_tokens: row.get(12)?,
        output_tokens: row.get(13)?,
        message: row.get(14)?,
    })
}

#[cfg(test)]
mod tests {
    use crate::storage::{EventRecord, FileCheckpoint, Storage};
    use std::path::Path;

    fn ev(offset: u64, session_id: &str, msg: &str) -> EventRecord {
        EventRecord {
            file_offset: offset,
            timestamp: None,
            session_id: Some(session_id.to_owned()),
            event_type: Some("log".to_owned()),
            level: Some("info".to_owned()),
            tool: Some("bash".to_owned()),
            status: Some("ok".to_owned()),
            message: Some(msg.to_owned()),
            duration_ms: Some(12),
            input_tokens: Some(10),
            output_tokens: Some(5),
            exit_code: Some(0),
        }
    }

    #[tokio::test]
    async fn lists_sessions_and_fetches_bounded_session_detail() {
        let storage = Storage::open(":memory:").unwrap();
        let cp = FileCheckpoint {
            file_dev: None,
            file_ino: None,
            byte_offset: 10,
        };
        tokio::task::spawn_blocking({
            let storage = storage.clone();
            move || {
                storage
                    .persist_batch(
                        Path::new("/tmp/a.jsonl"),
                        cp,
                        vec![ev(1, "s1", "one"), ev(2, "s1", "two")],
                    )
                    .unwrap();
                storage
                    .persist_batch(Path::new("/tmp/b.jsonl"), cp, vec![ev(1, "s2", "other")])
                    .unwrap();
            }
        })
        .await
        .unwrap();

        let sessions = storage.sessions_async(10, 0).await.unwrap();
        assert_eq!(sessions.len(), 2);

        let detail = storage
            .session_detail_async("s1".to_owned(), 1, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.session.event_count, 2);
        assert_eq!(detail.events.len(), 1);
        assert_eq!(detail.events[0].message.as_deref(), Some("two"));

        assert_eq!(
            storage
                .session_detail_async("missing".to_owned(), 10, 0)
                .await
                .unwrap(),
            None
        );
        storage.shutdown().await;
    }

    #[tokio::test]
    async fn fetches_bounded_same_file_event_context() {
        let storage = Storage::open(":memory:").unwrap();
        let cp = FileCheckpoint {
            file_dev: None,
            file_ino: None,
            byte_offset: 10,
        };
        tokio::task::spawn_blocking({
            let storage = storage.clone();
            move || {
                storage
                    .persist_batch(
                        Path::new("/tmp/a.jsonl"),
                        cp,
                        vec![
                            ev(1, "s1", "e1"),
                            ev(2, "s1", "e2"),
                            ev(3, "s1", "e3"),
                            ev(4, "s1", "e4"),
                        ],
                    )
                    .unwrap();
                storage
                    .persist_batch(Path::new("/tmp/b.jsonl"), cp, vec![ev(1, "s2", "other")])
                    .unwrap();
            }
        })
        .await
        .unwrap();

        let ctx = storage.event_context_async(3, 1).await.unwrap().unwrap();
        let messages: Vec<_> = ctx
            .events
            .iter()
            .filter_map(|e| e.message.as_deref())
            .collect();
        assert_eq!(messages, vec!["e2", "e3", "e4"]);
        assert_eq!(storage.event_context_async(99, 2).await.unwrap(), None);
        storage.shutdown().await;
    }
}
