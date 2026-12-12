pub(crate) mod jsonl;

use std::borrow::Cow;
use std::fmt;
use std::path::Path;

/// Normalized event record parsed from a log line.
///
/// String fields borrow directly from the underlying line buffer when no JSON
/// unescaping is required, and allocate only when escaped or converted to `'static`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedEvent<'a> {
    pub(crate) timestamp: Option<Cow<'a, str>>,
    pub(crate) session_id: Option<Cow<'a, str>>,
    pub(crate) event_type: Option<Cow<'a, str>>,
    pub(crate) level: Option<Cow<'a, str>>,
    pub(crate) tool: Option<Cow<'a, str>>,
    pub(crate) status: Option<Cow<'a, str>>,
    pub(crate) message: Option<Cow<'a, str>>,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) exit_code: Option<i32>,
}

impl ParsedEvent<'_> {
    #[allow(dead_code)]
    pub(crate) fn into_owned(self) -> ParsedEvent<'static> {
        ParsedEvent {
            timestamp: self.timestamp.map(|v| Cow::Owned(v.into_owned())),
            session_id: self.session_id.map(|v| Cow::Owned(v.into_owned())),
            event_type: self.event_type.map(|v| Cow::Owned(v.into_owned())),
            level: self.level.map(|v| Cow::Owned(v.into_owned())),
            tool: self.tool.map(|v| Cow::Owned(v.into_owned())),
            status: self.status.map(|v| Cow::Owned(v.into_owned())),
            message: self.message.map(|v| Cow::Owned(v.into_owned())),
            duration_ms: self.duration_ms,
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            exit_code: self.exit_code,
        }
    }
}

/// Errors returned by source adapters while parsing a log line.
#[derive(Debug)]
pub(crate) enum AdapterError {
    Json {
        adapter: &'static str,
        source: serde_json::Error,
    },
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json { adapter, source } => {
                write!(f, "adapter '{adapter}' failed to parse JSON line: {source}")
            }
        }
    }
}

impl std::error::Error for AdapterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json { source, .. } => Some(source),
        }
    }
}

/// Trait implemented by pluggable log-format adapters.
pub(crate) trait SourceAdapter: Send + Sync + fmt::Debug {
    fn name(&self) -> &'static str;
    fn supports_path(&self, path: &Path) -> bool;
    fn parse_line<'a>(&self, line: &'a [u8]) -> Result<Option<ParsedEvent<'a>>, AdapterError>;
}

/// Registry that resolves a file path to its matching [`SourceAdapter`].
#[derive(Debug)]
pub(crate) struct AdapterRegistry {
    adapters: Vec<Box<dyn SourceAdapter>>,
}

impl AdapterRegistry {
    pub(crate) fn with_defaults() -> Self {
        Self::new(vec![Box::new(jsonl::JsonlAdapter)])
    }

    pub(crate) fn new(adapters: Vec<Box<dyn SourceAdapter>>) -> Self {
        Self { adapters }
    }

    pub(crate) fn resolve(&self, path: &Path) -> Option<&dyn SourceAdapter> {
        self.adapters
            .iter()
            .find(|adapter| adapter.supports_path(path))
            .map(AsRef::as_ref)
    }
}
