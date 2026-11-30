# Token Trail

Zero-overhead observability for the Antigravity (`agy` CLI / IDE / App) Gemini coding harness using **MLflow**.

## Architecture

Instead of synchronous lifecycle hooks (which block the agent loop), `token_trail.collector` runs out-of-band on the host via `uv` and tails `~/.gemini/antigravity*/brain/*/.system_generated/logs/transcript.jsonl` along with `conversation_summaries.db` (read-only).

```mermaid
flowchart LR
    subgraph Antigravity["Antigravity Harness"]
        T["brain/*/transcript.jsonl"]
        DB["conversation_summaries.db"]
        S["status-latest.json (optional)"]
    end

    subgraph Host["Host Collector"]
        C["token_trail.collector"]
        ST["data/mlflow/collector_state.json"]
        C <-->|"checkpoints"| ST
    end

    subgraph Docker["Monitoring Layer"]
        M["MLflow Server"]
        EXP["Experiments"]
        RUN["Runs & Metrics"]
        TR["Traces"]
        M --> EXP
        M --> RUN
        M --> TR
    end

    T -->|"poll new steps"| C
    DB -->|"read-only metadata"| C
    S -.->|"cost, context, quota"| C
    C -->|"log_batch & start_trace"| M
```

- **Experiments**: Mapped from workspace URIs (e.g. `token-trail`, `smart-maths`, or `antigravity-default`).
- **Runs**: One MLflow Run per `(surface, conversation_id)` with `input_tokens`, `output_tokens`, `cache_read_tokens`, `total_turn_input_tokens`, `cache_hit_ratio`, and `tool_call_count` metrics.
- **Traces**: `LLM` and child `TOOL` spans per `PLANNER_RESPONSE` step, grouped by `mlflow.trace.session`.
- **Optional Status Snapshot**: If `~/.gemini/antigravity-cli/status-latest.json` exists, `total_usd`, `subagent_usd`, `context_used_pct`, and `quota_<bucket>_remaining_pct` are also logged.

## Usage

Start the MLflow server:

```bash
docker compose up -d
```

Start the collector using `uv`:

```bash
uv run token-trail
```

Open the MLflow UI at `http://localhost:5000`.
