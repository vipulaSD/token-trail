"""Zero-overhead out-of-band MLflow collector for Antigravity (agy) transcripts and status snapshots."""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import mlflow
from mlflow.entities import Metric, SpanType
from mlflow.tracking import MlflowClient

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("token-trail-collector")

GEMINI_DIR = Path(os.environ.get("GEMINI_DIR", str(Path.home() / ".gemini"))).expanduser()
STATE_FILE = Path(os.environ.get("STATE_FILE", "data/mlflow/collector_state.json"))
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "5"))
DEFAULT_EXPERIMENT = "antigravity-default"


def parse_iso_timestamp_ms(value: str | None) -> int:
    """Convert an ISO-8601 timestamp string to epoch milliseconds."""
    if not value:
        return int(time.time() * 1000)
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return int(dt.timestamp() * 1000)
    except ValueError:
        return int(time.time() * 1000)


def sanitize_metric_key(name: str) -> str:
    """Sanitize a string into a valid MLflow metric key."""
    return re.sub(r"[^a-zA-Z0-9_\-. /]", "_", name)


def load_state(path: Path) -> dict[str, Any]:
    """Load persisted collector state from disk."""
    if not path.exists():
        return {"steps": {}, "runs": {}, "status_mtime": 0.0}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {
            "steps": data.get("steps", {}),
            "runs": data.get("runs", {}),
            "status_mtime": float(data.get("status_mtime", 0.0)),
        }
    except (OSError, ValueError) as exc:
        logger.warning("Failed to load state from %s: %s", path, exc)
        return {"steps": {}, "runs": {}, "status_mtime": 0.0}


def save_state(path: Path, state: dict[str, Any]) -> None:
    """Atomically persist collector state to disk."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp_path.replace(path)


def extract_experiment_name(workspace_uris_raw: str) -> str:
    """Derive an MLflow experiment name from Antigravity workspace_uris JSON."""
    if not workspace_uris_raw:
        return DEFAULT_EXPERIMENT
    try:
        uris = json.loads(workspace_uris_raw)
    except ValueError:
        return DEFAULT_EXPERIMENT
    if not isinstance(uris, list) or not uris:
        return DEFAULT_EXPERIMENT
    first_uri = str(uris[0]).rstrip("/")
    name = Path(first_uri.removeprefix("file://")).name
    return name or DEFAULT_EXPERIMENT


def load_conversation_metadata(surface_dir: Path) -> dict[str, dict[str, Any]]:
    """Read conversation metadata from conversation_summaries.db in read-only mode."""
    db_path = surface_dir / "conversation_summaries.db"
    if not db_path.exists():
        return {}

    metadata: dict[str, dict[str, Any]] = {}
    uri = f"file:{db_path}?mode=ro&immutable=1"
    try:
        with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT conversation_id, title, workspace_uris,
                       parent_conversation_id, nesting_depth
                FROM conversation_summaries
                """
            )
            for row in rows:
                metadata[row["conversation_id"]] = {
                    "title": row["title"] or "",
                    "experiment": extract_experiment_name(row["workspace_uris"]),
                    "parent_conversation_id": row["parent_conversation_id"] or "",
                    "nesting_depth": int(row["nesting_depth"] or 0),
                }
    except sqlite3.Error as exc:
        logger.debug("Could not read %s: %s", db_path, exc)
    return metadata


def ensure_experiment(client: MlflowClient, name: str, cache: dict[str, str]) -> str:
    """Get or create an MLflow experiment ID by name."""
    if name in cache:
        return cache[name]
    exp = client.get_experiment_by_name(name)
    exp_id = exp.experiment_id if exp is not None else client.create_experiment(name)
    cache[name] = exp_id
    return exp_id


def ensure_run(
    client: MlflowClient,
    state: dict[str, Any],
    exp_cache: dict[str, str],
    surface: str,
    conv_id: str,
    meta: dict[str, Any],
) -> tuple[str, str]:
    """Get or create an MLflow Run for a (surface, conversation_id) pair."""
    state_key = f"{surface}:{conv_id}"
    exp_name = meta.get("experiment") or DEFAULT_EXPERIMENT
    exp_id = ensure_experiment(client, exp_name, exp_cache)

    run_id = state["runs"].get(state_key)
    if run_id:
        return run_id, exp_id

    tags = {
        "mlflow.runName": meta.get("title") or conv_id,
        "conversation_id": conv_id,
        "surface": surface,
        "title": meta.get("title") or "",
        "nesting_depth": str(meta.get("nesting_depth", 0)),
    }
    if meta.get("parent_conversation_id"):
        tags["parent_conversation_id"] = meta["parent_conversation_id"]

    run = client.create_run(experiment_id=exp_id, tags=tags)
    state["runs"][state_key] = run.info.run_id
    return run.info.run_id, exp_id


def build_step_metrics(record: dict[str, Any], step_idx: int, ts_ms: int) -> list[Metric]:
    """Extract token, cache, and tool call metrics from a transcript record."""
    input_tokens = int(record.get("input_tokens") or 0)
    output_tokens = int(record.get("output_tokens") or 0)
    cache_read_tokens = int(record.get("cache_read_tokens") or 0)
    total_turn_input = input_tokens + cache_read_tokens
    cache_hit_ratio = (cache_read_tokens / total_turn_input) if total_turn_input > 0 else 0.0
    tool_calls = record.get("tool_calls") or []

    values = {
        "input_tokens": float(input_tokens),
        "output_tokens": float(output_tokens),
        "cache_read_tokens": float(cache_read_tokens),
        "total_turn_input_tokens": float(total_turn_input),
        "cache_hit_ratio": float(cache_hit_ratio),
        "tool_call_count": float(len(tool_calls)),
    }
    return [Metric(key=k, value=v, timestamp=ts_ms, step=step_idx) for k, v in values.items()]


def emit_planner_trace(
    client: MlflowClient,
    exp_id: str,
    surface: str,
    conv_id: str,
    record: dict[str, Any],
    start_ns: int,
    end_ns: int,
) -> None:
    """Emit an MLflow trace for a PLANNER_RESPONSE step and its tool calls."""
    model = record.get("model") or "unknown"
    tool_calls = record.get("tool_calls") or []
    input_tokens = int(record.get("input_tokens") or 0)
    output_tokens = int(record.get("output_tokens") or 0)
    cache_read_tokens = int(record.get("cache_read_tokens") or 0)

    tags = {
        "mlflow.trace.session": conv_id,
        "conversation_id": conv_id,
        "surface": surface,
        "model": model,
    }
    attributes = {
        "mlflow.chat.model": model,
        "step_index": record.get("step_index"),
        "mlflow.chat.tokenUsage": {
            "input_tokens": input_tokens + cache_read_tokens,
            "output_tokens": output_tokens,
            "cache_read_input_tokens": cache_read_tokens,
        },
    }

    try:
        root_span = client.start_trace(
            name=f"planner:{model}",
            span_type=SpanType.LLM,
            inputs={"step_index": record.get("step_index"), "model": model},
            attributes=attributes,
            tags=tags,
            start_time_ns=start_ns,
            experiment_id=exp_id,
        )
        for idx, tc in enumerate(tool_calls):
            if not isinstance(tc, dict):
                continue
            tool_name = tc.get("name") or f"tool_{idx}"
            child = client.start_span(
                trace_id=root_span.trace_id,
                parent_id=root_span.span_id,
                name=tool_name,
                span_type=SpanType.TOOL,
                inputs=tc.get("args") or {},
                start_time_ns=start_ns,
            )
            client.end_span(
                trace_id=root_span.trace_id,
                span_id=child.span_id,
                outputs={"dispatched": True},
                end_time_ns=end_ns,
            )
        client.end_trace(
            trace_id=root_span.trace_id,
            outputs={
                "output_tokens": output_tokens,
                "tool_calls": [tc.get("name") for tc in tool_calls if isinstance(tc, dict)],
            },
            end_time_ns=end_ns,
        )
    except Exception as exc:
        logger.debug("Trace emission skipped for %s step %s: %s", conv_id, record.get("step_index"), exc)


def process_transcript(
    client: MlflowClient,
    state: dict[str, Any],
    exp_cache: dict[str, str],
    surface: str,
    conv_id: str,
    transcript_path: Path,
    meta: dict[str, Any],
) -> bool:
    """Process any new lines in a transcript.jsonl file. Returns True if state changed."""
    state_key = f"{surface}:{conv_id}"
    last_step = int(state["steps"].get(state_key, -1))

    records: list[dict[str, Any]] = []
    try:
        with transcript_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                step_idx = rec.get("step_index")
                if isinstance(step_idx, int) and step_idx > last_step:
                    records.append(rec)
    except OSError as exc:
        logger.debug("Failed to read %s: %s", transcript_path, exc)
        return False

    if not records:
        return False

    run_id, exp_id = ensure_run(client, state, exp_cache, surface, conv_id, meta)
    metrics_batch: list[Metric] = []
    max_step = last_step

    for i, rec in enumerate(records):
        step_idx = int(rec["step_index"])
        max_step = max(max_step, step_idx)
        ts_ms = parse_iso_timestamp_ms(rec.get("created_at"))
        rec_type = rec.get("type")

        if rec_type in ("PLANNER_RESPONSE", "CHECKPOINT"):
            metrics_batch.extend(build_step_metrics(rec, step_idx, ts_ms))

        if rec_type == "PLANNER_RESPONSE":
            next_ts_ms = (
                parse_iso_timestamp_ms(records[i + 1].get("created_at"))
                if i + 1 < len(records)
                else ts_ms + 1
            )
            start_ns = ts_ms * 1_000_000
            end_ns = max(start_ns + 1_000_000, next_ts_ms * 1_000_000)
            emit_planner_trace(client, exp_id, surface, conv_id, rec, start_ns, end_ns)

    if metrics_batch:
        client.log_batch(run_id=run_id, metrics=metrics_batch)

    state["steps"][state_key] = max_step
    logger.info(
        "Synced %s/%s up to step %d (%d metrics)",
        surface,
        conv_id[:8],
        max_step,
        len(metrics_batch),
    )
    return True


def process_status_snapshot(
    client: MlflowClient,
    state: dict[str, Any],
    exp_cache: dict[str, str],
    meta_by_surface: dict[str, dict[str, dict[str, Any]]],
) -> bool:
    """Ingest optional status-latest.json snapshot for cost, context, and quota metrics."""
    status_path = GEMINI_DIR / "antigravity-cli" / "status-latest.json"
    if not status_path.exists():
        return False

    try:
        mtime = status_path.stat().st_mtime
        if mtime <= float(state.get("status_mtime", 0.0)):
            return False
        payload = json.loads(status_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.debug("Could not read status snapshot: %s", exc)
        return False

    conv_id = payload.get("conversation_id")
    if not conv_id:
        return False

    surface = "antigravity-cli"
    meta = meta_by_surface.get(surface, {}).get(conv_id, {})
    run_id, _ = ensure_run(client, state, exp_cache, surface, conv_id, meta)
    ts_ms = int(mtime * 1000)
    metrics: list[Metric] = []

    cost = payload.get("cost") or {}
    if cost.get("total_usd") is not None:
        metrics.append(Metric("total_usd", float(cost["total_usd"]), ts_ms, 0))
    if cost.get("subagent_usd") is not None:
        metrics.append(Metric("subagent_usd", float(cost["subagent_usd"]), ts_ms, 0))

    cw = payload.get("context_window") or {}
    if cw.get("used_percentage") is not None:
        metrics.append(Metric("context_used_pct", float(cw["used_percentage"]), ts_ms, 0))

    quota = payload.get("quota") or {}
    for bucket, info in quota.items():
        if isinstance(info, dict) and info.get("remaining_fraction") is not None:
            key = sanitize_metric_key(f"quota_{bucket}_remaining_pct")
            metrics.append(Metric(key, float(info["remaining_fraction"]) * 100.0, ts_ms, 0))

    if metrics:
        client.log_batch(run_id=run_id, metrics=metrics)

    state["status_mtime"] = mtime
    return True


def poll_once(client: MlflowClient, state: dict[str, Any], exp_cache: dict[str, str]) -> None:
    """Scan all Antigravity surfaces for updated transcripts and status snapshots."""
    changed = False
    meta_by_surface: dict[str, dict[str, dict[str, Any]]] = {}

    for surface_dir in sorted(GEMINI_DIR.glob("antigravity*")):
        if not surface_dir.is_dir() or surface_dir.name == "antigravity-backup":
            continue
        surface = surface_dir.name
        meta_map = load_conversation_metadata(surface_dir)
        meta_by_surface[surface] = meta_map

        brain_dir = surface_dir / "brain"
        if not brain_dir.is_dir():
            continue

        for transcript_path in sorted(brain_dir.glob("*/.system_generated/logs/transcript.jsonl")):
            conv_id = transcript_path.parents[2].name
            meta = meta_map.get(conv_id, {})
            if process_transcript(client, state, exp_cache, surface, conv_id, transcript_path, meta):
                changed = True

    if process_status_snapshot(client, state, exp_cache, meta_by_surface):
        changed = True

    if changed:
        save_state(STATE_FILE, state)


def main() -> None:
    """Run the polling loop until interrupted."""
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000")
    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient(tracking_uri=tracking_uri)
    state = load_state(STATE_FILE)
    exp_cache: dict[str, str] = {}

    logger.info("Starting collector (tracking=%s, gemini_dir=%s)", tracking_uri, GEMINI_DIR)
    while True:
        try:
            poll_once(client, state, exp_cache)
        except Exception as exc:
            logger.warning("Poll cycle failed (will retry): %s", exc)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
