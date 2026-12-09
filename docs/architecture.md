# Token Trail Architecture

Token Trail is a **performance-focused learning project** exploring how to build a fast, low-footprint, single-binary local observability service from scratch.

See [ADR-001: Local AI Coding Harness Observability Stack Architecture](./adr/001-local-ai-observability-stack.md) for the initial architecture decision record, and [Learning & Development Roadmap](./roadmap.md) for planned milestones.

---

## Core Components

- **Event-driven filesystem watching (`notify` + Tokio):** Passively observe user-configured log directories without polling overhead or wrapping external binaries.
- **Embedded vectorized analytics (`duckdb`):** Run columnar SQL aggregations (percentiles, error rates, latency distributions) in-process, offloading synchronous database work onto blocking threads via `tokio::task::spawn_blocking`.
- **Single-binary static asset delivery (`axum` + `rust-embed`):** Bundle compiled single-page application (SPA) assets directly into the Rust executable with MIME detection and SPA fallback routing.
- **Fine-grained UI reactivity and canvas charting (`SolidJS` + `ECharts`):** Render dense time-series visualizations without virtual DOM diffing overhead.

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

    LOGS -->|"Filesystem events"| WATCH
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
| `docs/roadmap.md` | Learning & development milestones and performance focus areas |

---

## Configuration and Packaging

Environment variables control all runtime behavior so log sources stay decoupled and user-configurable. See the [Configuration table](../README.md#configuration) for supported variables and defaults.

The Rust server embeds `web/dist/` at compile time using `rust-embed`, so build the frontend bundle before compiling the Rust binary. See [Quick Start](../README.md#quick-start-single-binary) and [Local Development](../README.md#local-development) for exact build and dev-server commands.
