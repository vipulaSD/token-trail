use super::{AdapterError, ParsedEvent, SourceAdapter};
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use std::borrow::Cow;
use std::ffi::OsStr;
use std::fmt;
use std::path::Path;

/// Adapter for newline-delimited JSON (`.jsonl` / `.ndjson`) log files.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct JsonlAdapter;

impl SourceAdapter for JsonlAdapter {
    fn name(&self) -> &'static str {
        "jsonl"
    }

    fn supports_path(&self, path: &Path) -> bool {
        path.extension().and_then(OsStr::to_str).is_some_and(|ext| {
            ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson")
        })
    }

    fn parse_line<'a>(&self, line: &'a [u8]) -> Result<Option<ParsedEvent<'a>>, AdapterError> {
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            return Ok(None);
        }

        let raw = serde_json::from_slice::<RawJsonlEvent<'a>>(trimmed).map_err(|source| {
            AdapterError::Json {
                adapter: self.name(),
                source,
            }
        })?;

        Ok(Some(ParsedEvent {
            timestamp: raw.timestamp,
            session_id: raw.session_id,
            event_type: raw.event_type,
            level: raw.level,
            tool: raw.tool,
            status: raw.status,
            message: raw.message,
            duration_ms: raw.duration_ms,
            input_tokens: raw.input_tokens,
            output_tokens: raw.output_tokens,
            exit_code: raw.exit_code,
        }))
    }
}

#[derive(Deserialize)]
struct RawJsonlEvent<'a> {
    #[serde(
        default,
        borrow,
        alias = "ts",
        alias = "time",
        deserialize_with = "deserialize_opt_cow"
    )]
    timestamp: Option<Cow<'a, str>>,
    #[serde(
        default,
        borrow,
        alias = "session",
        deserialize_with = "deserialize_opt_cow"
    )]
    session_id: Option<Cow<'a, str>>,
    #[serde(
        default,
        borrow,
        alias = "type",
        alias = "kind",
        alias = "event",
        deserialize_with = "deserialize_opt_cow"
    )]
    event_type: Option<Cow<'a, str>>,
    #[serde(
        default,
        borrow,
        alias = "severity",
        deserialize_with = "deserialize_opt_cow"
    )]
    level: Option<Cow<'a, str>>,
    #[serde(
        default,
        borrow,
        alias = "tool_name",
        deserialize_with = "deserialize_opt_cow"
    )]
    tool: Option<Cow<'a, str>>,
    #[serde(default, borrow, deserialize_with = "deserialize_opt_cow")]
    status: Option<Cow<'a, str>>,
    #[serde(
        default,
        borrow,
        alias = "msg",
        deserialize_with = "deserialize_opt_cow"
    )]
    message: Option<Cow<'a, str>>,
    #[serde(default, alias = "latency_ms")]
    duration_ms: Option<u64>,
    #[serde(default, alias = "prompt_tokens")]
    input_tokens: Option<u64>,
    #[serde(default, alias = "completion_tokens")]
    output_tokens: Option<u64>,
    #[serde(default)]
    exit_code: Option<i32>,
}

struct CowStrVisitor;

impl<'de> Visitor<'de> for CowStrVisitor {
    type Value = Cow<'de, str>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a string")
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cow::Borrowed(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cow::Owned(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cow::Owned(v))
    }
}

struct OptCowStrVisitor;

impl<'de> Visitor<'de> for OptCowStrVisitor {
    type Value = Option<Cow<'de, str>>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an optional string")
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(None)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(CowStrVisitor).map(Some)
    }
}

fn deserialize_opt_cow<'de, D>(deserializer: D) -> Result<Option<Cow<'de, str>>, D::Error>
where
    D: Deserializer<'de>,
{
    deserializer.deserialize_option(OptCowStrVisitor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supports_jsonl_and_ndjson_case_insensitively() {
        let adapter = JsonlAdapter;
        assert!(adapter.supports_path(Path::new("/tmp/agent.jsonl")));
        assert!(adapter.supports_path(Path::new("/tmp/agent.NDJSON")));
        assert!(adapter.supports_path(Path::new("trace.JsonL")));
        assert!(!adapter.supports_path(Path::new("/tmp/agent.json")));
        assert!(!adapter.supports_path(Path::new("/tmp/agent.log")));
        assert!(!adapter.supports_path(Path::new("/tmp/noext")));
    }

    #[test]
    fn parses_valid_jsonl_zero_copy_for_unescaped_fields() {
        let adapter = JsonlAdapter;
        let line = br#"{"ts":"2026-12-12T00:00:00Z","session":"s-1","kind":"tool_call","severity":"info","tool_name":"run_command","status":"ok","msg":"done","latency_ms":42,"prompt_tokens":100,"completion_tokens":25,"exit_code":0}"#;

        let event = adapter
            .parse_line(line)
            .expect("valid jsonl should parse")
            .expect("non-empty line should yield event");

        assert!(matches!(
            event.timestamp,
            Some(Cow::Borrowed("2026-12-12T00:00:00Z"))
        ));
        assert!(matches!(event.session_id, Some(Cow::Borrowed("s-1"))));
        assert!(matches!(event.event_type, Some(Cow::Borrowed("tool_call"))));
        assert!(matches!(event.level, Some(Cow::Borrowed("info"))));
        assert!(matches!(event.tool, Some(Cow::Borrowed("run_command"))));
        assert!(matches!(event.status, Some(Cow::Borrowed("ok"))));
        assert!(matches!(event.message, Some(Cow::Borrowed("done"))));
        assert_eq!(event.duration_ms, Some(42));
        assert_eq!(event.input_tokens, Some(100));
        assert_eq!(event.output_tokens, Some(25));
        assert_eq!(event.exit_code, Some(0));
    }

    #[test]
    fn handles_escaped_strings_as_owned_cow() {
        let adapter = JsonlAdapter;
        let line = br#"{"tool":"edit_file","message":"hello \"world\""}"#;

        let event = adapter
            .parse_line(line)
            .expect("escaped jsonl should parse")
            .expect("non-empty line should yield event");

        assert!(matches!(event.tool, Some(Cow::Borrowed("edit_file"))));
        assert!(matches!(
            event.message,
            Some(Cow::Owned(ref s)) if s == "hello \"world\""
        ));
    }

    #[test]
    fn skips_blank_and_whitespace_lines() {
        let adapter = JsonlAdapter;
        assert_eq!(adapter.parse_line(b"").unwrap(), None);
        assert_eq!(adapter.parse_line(b"   \t\r\n").unwrap(), None);
    }

    #[test]
    fn accepts_empty_and_unknown_field_objects() {
        let adapter = JsonlAdapter;
        let event = adapter
            .parse_line(br#"{"extra_field":123,"nested":{"a":true}}"#)
            .expect("unknown fields should be ignored")
            .expect("object should yield event");

        assert_eq!(event.timestamp, None);
        assert_eq!(event.tool, None);
        assert_eq!(event.duration_ms, None);
    }

    #[test]
    fn rejects_malformed_json_and_non_objects() {
        let adapter = JsonlAdapter;
        assert!(matches!(
            adapter.parse_line(b"{not valid json"),
            Err(AdapterError::Json {
                adapter: "jsonl",
                ..
            })
        ));
        assert!(matches!(
            adapter.parse_line(b"[1, 2, 3]"),
            Err(AdapterError::Json {
                adapter: "jsonl",
                ..
            })
        ));
    }
}
