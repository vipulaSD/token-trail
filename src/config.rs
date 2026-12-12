use std::env;
use std::fmt;
use std::net::{AddrParseError, SocketAddr};
use std::path::PathBuf;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_DB_PATH: &str = "token-trail.duckdb";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConfigError {
    InvalidBindAddr {
        value: String,
        source: AddrParseError,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBindAddr { value, source } => {
                write!(f, "invalid TOKEN_TRAIL_BIND_ADDR '{value}': {source}")
            }
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidBindAddr { source, .. } => Some(source),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    pub(crate) bind_addr: SocketAddr,
    pub(crate) db_path: String,
    pub(crate) watch_paths: Vec<PathBuf>,
}

impl Config {
    pub(crate) fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| env::var(key).ok())
    }

    pub(crate) fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let raw_addr = get("TOKEN_TRAIL_BIND_ADDR");
        let raw_addr = raw_addr
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_BIND_ADDR);

        let bind_addr =
            raw_addr
                .parse::<SocketAddr>()
                .map_err(|source| ConfigError::InvalidBindAddr {
                    value: raw_addr.to_owned(),
                    source,
                })?;

        let db_path = get("TOKEN_TRAIL_DB_PATH")
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_DB_PATH)
            .to_owned();

        let watch_paths = get("TOKEN_TRAIL_WATCH_PATHS").map_or_default(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .collect()
        });

        Ok(Self {
            bind_addr,
            db_path,
            watch_paths,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn defaults_when_unset() {
        let vars: HashMap<String, String> = HashMap::new();
        let cfg =
            Config::from_lookup(|k| vars.get(k).cloned()).expect("default config should parse");
        assert_eq!(cfg.bind_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(cfg.db_path, "token-trail.duckdb");
        assert_eq!(cfg.watch_paths, Vec::<PathBuf>::new());
    }

    #[test]
    fn parses_custom_values_and_trims_watch_paths() {
        let vars = HashMap::from([
            (
                "TOKEN_TRAIL_BIND_ADDR".to_owned(),
                "0.0.0.0:9090".to_owned(),
            ),
            ("TOKEN_TRAIL_DB_PATH".to_owned(), ":memory:".to_owned()),
            (
                "TOKEN_TRAIL_WATCH_PATHS".to_owned(),
                " /path/to/logs , , /path/to/other ".to_owned(),
            ),
        ]);
        let cfg =
            Config::from_lookup(|k| vars.get(k).cloned()).expect("custom config should parse");
        assert_eq!(cfg.bind_addr, "0.0.0.0:9090".parse().unwrap());
        assert_eq!(cfg.db_path, ":memory:");
        assert_eq!(
            cfg.watch_paths,
            vec![
                PathBuf::from("/path/to/logs"),
                PathBuf::from("/path/to/other")
            ]
        );
    }

    #[test]
    fn rejects_invalid_bind_addr() {
        let vars = HashMap::from([("TOKEN_TRAIL_BIND_ADDR".to_owned(), "not-an-addr".to_owned())]);
        let err =
            Config::from_lookup(|k| vars.get(k).cloned()).expect_err("invalid bind addr must fail");
        assert!(matches!(
            err,
            ConfigError::InvalidBindAddr { ref value, .. } if value == "not-an-addr"
        ));
        assert!(err.to_string().contains("TOKEN_TRAIL_BIND_ADDR"));
    }
}
