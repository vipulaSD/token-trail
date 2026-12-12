# Token Trail

A **performance-focused learning project** exploring how to build a fast, low-footprint, single-binary local observability service for AI coding agent logs using **Rust**, **embedded DuckDB**, **Axum**, **SolidJS**, and **ECharts**.

Current status: Milestone 2 (Pluggable Source Adapters & Incremental Ingestion). See the [Roadmap](./docs/roadmap.md) for planned work.

- [ADR-001: Local AI Coding Harness Observability Stack Architecture](./docs/adr/001-local-ai-observability-stack.md)
- [Architecture Guide](./docs/architecture.md)
- [Learning & Development Roadmap](./docs/roadmap.md)

## Overview

Token Trail is built to explore systems and UI performance concepts end-to-end:

- **Passive filesystem observation** via `notify` over user-configured log directories
- **In-process columnar analytics** via embedded `duckdb`
- **Single-binary delivery** via `axum` and compile-time static asset embedding (`rust-embed`)
- **Fine-grained UI reactivity & canvas charting** via `SolidJS`, `TypeScript`, and `ECharts`

## Prerequisites

- **Rust toolchain** (`cargo`, `rustc`, `rustfmt`, `clippy`). `duckdb` uses a system `libduckdb` or automatically downloads the prebuilt library at build time.
- **Node.js** and **pnpm** for the frontend (`web/`)

## Quick Start (Single Binary)

Build the frontend bundle first so `rust-embed` can package it into the Rust binary:

```bash
pnpm --dir web install
pnpm --dir web build
cargo run --release
```

Open `http://127.0.0.1:8080` in your browser.

To watch one or more local log directories:

```bash
TOKEN_TRAIL_WATCH_PATHS="/path/to/agent-logs,/path/to/other-logs" cargo run --release
```

## Local Development

Run the Rust backend and Vite dev server in separate terminals (Vite proxies `/api/*` to `http://127.0.0.1:8080`):

```bash
# Terminal 1: Backend API
cargo run

# Terminal 2: Frontend dev server with Hot Module Replacement (HMR)
pnpm --dir web dev
```

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `TOKEN_TRAIL_BIND_ADDR` | `127.0.0.1:8080` | HTTP server bind address (`ip:port`) |
| `TOKEN_TRAIL_DB_PATH` | `token-trail.duckdb` | DuckDB file path, or `:memory:` for ephemeral storage |
| `TOKEN_TRAIL_WATCH_PATHS` | *(empty)* | Comma-separated list of directories or files to watch |
| `RUST_LOG` | `token_trail=info` | Log level filter for `tracing-subscriber` |

## Verification

Frontend checks (`web/`):

```bash
pnpm --dir web run typecheck
pnpm --dir web run lint
pnpm --dir web run build
```

Backend checks (run after `pnpm --dir web run build`):

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Versioning

This project uses [CalVer](https://calver.org/) in `YYYY.M.PATCH` format (e.g. `2026.12.0`, using an unpadded month for Cargo and npm compatibility).

## License

Licensed under the [Apache License 2.0](./LICENSE).
