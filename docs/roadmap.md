# Token Trail Learning & Development Roadmap

Token Trail is a **performance-focused learning project** built incrementally. Each milestone explores a concrete systems or UI performance topic while keeping the service self-contained and user-configurable.

- [ADR-001: Local AI Coding Harness Observability Stack Architecture](./adr/001-local-ai-observability-stack.md)
- [Architecture Guide](./architecture.md)

---

## Milestones

### 1. Walking Skeleton *(completed)*
- **Focus:** End-to-end single-binary structure, async/sync boundary hygiene, and minimal runtime footprint.
- **Scope:**
  - Environment-based configuration (`TOKEN_TRAIL_BIND_ADDR`, `TOKEN_TRAIL_DB_PATH`, `TOKEN_TRAIL_WATCH_PATHS`).
  - Embedded DuckDB connection wrapper with `tokio::task::spawn_blocking` offloading.
  - Passive `notify` filesystem watcher over user-configured paths.
  - Axum HTTP API (`/api/health`) and `rust-embed` SPA asset delivery.
  - SolidJS + TypeScript + ECharts UI shell.

### 2. Pluggable Source Adapters & Incremental Ingestion *(completed)*
- **Focus:** Zero-copy / low-allocation streaming parsing and byte-offset checkpointing.
- **Scope:**
  - Trait-based adapter boundary for common structured log formats (JSONL / NDJSON).
  - Incremental tailing of growing log files with rotation/truncation handling.
  - Debounced event batching from `notify` into bounded async channels.

### 3. Normalized Analytical Schema (DuckDB) *(completed)*
- **Focus:** Columnar storage layout, batch inserts, and compression-friendly types.
- **Scope:**
  - Normalized DuckDB tables for sessions, events, tool invocations, and token/latency metrics.
  - Appender / prepared-statement batch ingestion to minimize write transaction overhead.
  - Time-partitioned or indexed query paths for fast range scans.

### 4. Time-Windowed Aggregation & Drill-Down API *(current)*
- **Focus:** Fast analytical SQL queries (percentiles, error rates) and bounded payload retrieval.
- **Scope:**
  - Time-windowed summary endpoints (tool frequency, p50/p95 latency, error rates).
  - Session and event drill-down endpoints for inspecting full `stdout`/`stderr` payloads and surrounding transcripts.

### 5. Interactive Dashboards & Performance Benchmarks
- **Focus:** Canvas rendering throughput in ECharts and reproducible ingestion/query benchmarks.
- **Scope:**
  - Interactive time-range filtering, latency distribution charts, and session trace views in SolidJS + ECharts.
  - Synthetic log generators and Criterion/load benchmarks measuring ingestion rate (events/sec), memory resident set size (RSS), and p95 query latency.
