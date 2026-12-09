# ADR-001: Local AI Coding Harness Observability Stack Architecture

- **Status:** Decided
- **Date:** 2026-12-01
- **Context:** Performance-focused learning project for local workstation & homelab log observability

---

## 1. Context & Goals

This is a hands-on learning project focused on building a fast, self-contained local observability service from scratch. As a practical domain, it targets logs and execution traces produced by local AI coding agents (shell commands, file reads/edits, and subagent invocations), with the following engineering goals:

1. **Passive, decoupled observation:** Explore event-driven filesystem watching over user-configured local log directories without modifying or wrapping external tools.
2. **Fast time-windowed analytics & drill-down:** Practice embedded columnar SQL aggregation (by tool, binary, error rate, and p95 latency) paired with fast drill-down into full `stdout`/`stderr` payloads and session transcripts.
3. **High runtime performance & minimal footprint:** Focus on low CPU and memory overhead, fast startup, and single-binary deployment on a local workstation or homelab.
4. **End-to-end type safety & reactive UI performance:** Combine Rust's type system with fine-grained reactivity and high-throughput canvas charting in TypeScript.

---

## 2. Decision

We will build a **self-contained, single-binary local observability service** using the following architecture:

```mermaid
flowchart LR
    LOGS["Configurable Local Log Paths<br/>(JSONL / NDJSON / Structured Logs)"]
    WATCH["Passive Watcher<br/>(Rust, notify)"]
    DB["Embedded DuckDB<br/>(Normalized)"]
    API["Axum HTTP API<br/>(rust-embed)"]
    UI["SolidJS + ECharts<br/>(TypeScript)"]

    LOGS --> WATCH --> DB --> API --> UI
```

---

## 3. Non-Goals

- Distributed, multi-node, or multi-tenant telemetry collection.
- Wrapping or modifying external AI coding agent CLIs.
- Replacing general-purpose OpenTelemetry or APM platforms.

---

## 4. Alternatives Considered

- **SQLite instead of DuckDB:** SQLite offers mature single-file storage, but DuckDB provides native columnar compression and vectorized SQL aggregations (percentiles, window functions) with minimal tuning.
- **Separate frontend and backend deployments:** Serving the UI from a standalone Node or static server avoids compile-time asset embedding, but adds deployment steps compared to a single binary.

---

## 5. Trade-offs & Consequences

- **Async/sync boundary:** Embedded DuckDB calls are synchronous and must run inside `tokio::task::spawn_blocking` to avoid stalling the async HTTP server.
- **Build coupling:** `rust-embed` packages `web/dist/` at compile time, so release builds require building the frontend bundle first.
- **Single-process writer:** Embedded DuckDB keeps deployment self-contained, at the cost of limiting concurrent external write access to the database file.
