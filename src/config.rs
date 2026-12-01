use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_DB_PATH: &str = "token-trail.duckdb";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub bind_addr: SocketAddr,
    pub db_path: String,
    pub watch_paths: Vec<PathBuf>,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let vars: HashMap<String, String> = env::vars().collect();
        Self::from_vars(&vars)
    }

    pub fn from_vars(vars: &HashMap<String, String>) -> Result<Self, String> {
        let raw_addr = vars
            .get("TOKEN_TRAIL_BIND_ADDR")
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_BIND_ADDR);

        let bind_addr = raw_addr
            .trim()
            .parse::<SocketAddr>()
            .map_err(|err| format!("invalid TOKEN_TRAIL_BIND_ADDR '{raw_addr}': {err}"))?;

        let db_path = vars
            .get("TOKEN_TRAIL_DB_PATH")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_DB_PATH)
            .to_owned();

        let watch_paths = vars
            .get("TOKEN_TRAIL_WATCH_PATHS")
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();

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

    #[test]
    fn defaults_when_unset() {
        let vars = HashMap::new();
        let cfg = Config::from_vars(&vars).expect("default config should parse");
        assert_eq!(cfg.bind_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(cfg.db_path, "token-trail.duckdb");
        assert!(cfg.watch_paths.is_empty());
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
        let cfg = Config::from_vars(&vars).expect("custom config should parse");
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
        let err = Config::from_vars(&vars).expect_err("invalid bind addr must fail");
        assert!(err.contains("TOKEN_TRAIL_BIND_ADDR"));
    }
}
