# Token Trail Architecture

Token Trail is a **performance-focused learning project** exploring how to build a fast, low-footprint, single-binary local observability service from scratch.

See [ADR-001: Local AI Coding Harness Observability Stack Architecture](./adr/001-local-ai-observability-stack.md) for the initial architecture decision record.

---

## Overview & Performance Focus

The project is structured around hands-on exploration of systems and UI performance techniques:

- **Event-driven filesystem watching (`notify` + Tokio):** Passively observe user-configured log directories without polling overhead or wrapping external binaries.
- **Embedded vectorized analytics (`duckdb`):** Run columnar SQL aggregations (percentiles, error rates, latency distributions) in-process, offloading synchronous database work onto blocking threads via `tokio::task::spawn_blocking`.
- **Single-binary static asset delivery (`axum` + `rust-embed`):** Bundle the compiled frontend assets directly into the Rust executable with MIME detection and SPA fallback routing.
- **Fine-grained UI reactivity & canvas charting (`SolidJS` + `ECharts`):** Render dense time-series visualizations without virtual DOM diffing overhead.

---

## System Pipeline

```mermaid
flowchart LR
    LOGS["Configurable Log Paths<br/>(JSONL / NDJSON / Structured Logs)"]
    WATCH["Passive Watcher<br/>(notify)"]
    ADAPT["Source Adapters<br/>(planned)"]
    DB["Embedded DuckDB<br/>(Columnar Storage)"]
    API["Axum HTTP API<br/>(+ rust-embed)"]
    UI["SolidJS + ECharts<br/>(TypeScript SPA)"]

    LOGS -->|"FS events"| WATCH
    WATCH -->|"new/updated files"| ADAPT
    ADAPT -->|"normalized records"| DB
    DB -->|"analytical queries"| API
    API -->|"/api/* & static assets"| UI
```

---

## Repository Layout

| Path | Responsibility |
| --- | --- |
| `src/main.rs` | Binary entrypoint, `tracing` initialization, component wiring, graceful shutdown |
| `src/config.rs` | Environment-based runtime configuration and validation |
| `src/watcher.rs` | Non-blocking passive filesystem watcher (`notify`) over configured paths |
| `src/storage.rs` | Embedded DuckDB connection wrapper and health verification |
| `src/server.rs` | Axum HTTP API (`/api/health`) and `rust-embed` static SPA asset serving |
| `web/` | SolidJS + TypeScript + Vite + ECharts frontend application |
| `docs/adr/` | Architecture Decision Records |

---

## Configuration Model

All runtime behavior is controlled via environment variables so log sources remain decoupled and user-configurable:

| Variable | Default | Description |
| --- | --- | --- |
| `TOKEN_TRAIL_BIND_ADDR` | `127.0.0.1:8080` | Socket address (`ip:port`) for the HTTP server |
| `TOKEN_TRAIL_DB_PATH` | `token-trail.duckdb` | Path to the DuckDB database file (supports `:memory:`) |
| `TOKEN_TRAIL_WATCH_PATHS` | *(empty)* | Comma-separated list of directories or files to watch passively (e.g. `/path/to/agent-logs`) |
| `RUST_LOG` | `token_trail=info` | `tracing-subscriber` log filter directive |

---

## Build & Single-Binary Packaging

The Rust server embeds `web/dist/` at compile time using `rust-embed`. Because of this, the frontend bundle must be built before compiling the Rust binary:

1. Install frontend dependencies and build `web/dist/`:
   ```bash
   pnpm --dir web install
   pnpm --dir web build
   ```
2. Compile the Rust binary (which embeds `web/dist/`):
   ```bash
   cargo build --release
   ```

During local frontend development, run `cargo run` on port `8080` alongside `pnpm --dir web dev` on port `5173`; Vite proxies `/api/*` requests to the Axum backend.

---

## Learning & Development Roadmap

1. **Walking skeleton** *(current)*: Single-binary HTTP server, embedded DuckDB health check, passive `notify` watcher, and SolidJS + ECharts UI shell.
2. **Pluggable source adapters**: Streaming, incremental parsers for common structured log formats (JSONL/NDJSON).
3. **Normalized analytical schema**: DuckDB tables and indexes tuned for time-windowed command, latency, and error-rate queries.
4. **Aggregation & drill-down API**: Time-range filtering, p95 latency breakdowns, and full session/payload inspection endpoints.
5. **Interactive dashboards & benchmarks**: ECharts time-series/distribution views and ingestion/query throughput benchmarks.
