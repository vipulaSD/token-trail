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
    LOGS["Configurable Local Log Paths\n(JSONL / NDJSON / Structured Logs)"]
    WATCH["Passive Watcher\n(Rust · notify)"]
    DB["Embedded DuckDB\n(Normalized)"]
    API["Axum HTTP API\n(rust-embed)"]
    UI["SolidJS + ECharts\n(TypeScript)"]

    LOGS --> WATCH --> DB --> API --> UI
```
