import * as echarts from "echarts";
import {
  createEffect,
  createMemo,
  createSignal,
  Errored,
  For,
  Loading,
  onSettled,
  Show,
} from "solid-js";
import {
  fetchHealth,
  fetchSessionDetail,
  fetchSessions,
  fetchSummary,
  type ToolSummary,
} from "./api";

const WINDOWS = [
  { label: "15m", secs: 900 },
  { label: "1h", secs: 3600 },
  { label: "6h", secs: 21_600 },
  { label: "24h", secs: 86_400 },
  { label: "7d", secs: 604_800 },
] as const;

const fmtNum = (n: number) => n.toLocaleString();
const fmtMs = (n: number | null) => (n === null ? "—" : `${n.toFixed(1)} ms`);
const fmtPct = (n: number) => `${(n * 100).toFixed(1)}%`;
const fmtTime = (iso: string) =>
  new Date(iso).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
const fmtError = (err: unknown) =>
  err instanceof Error ? err.message : "Backend unavailable";

function ToolsChart(props: { tools: ToolSummary[] }) {
  let container: HTMLDivElement | undefined;
  let chart: echarts.ECharts | undefined;

  const updateChart = (tools: ToolSummary[]) => {
    if (!chart) return;
    chart.setOption({
      backgroundColor: "transparent",
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, right: 0, textStyle: { color: "#8b949e" } },
      grid: { left: 48, right: 16, top: 32, bottom: 32 },
      xAxis: {
        type: "category",
        data: tools.map((t) => t.tool),
        axisLine: { lineStyle: { color: "#30363d" } },
        axisLabel: { color: "#8b949e" },
      },
      yAxis: {
        type: "value",
        minInterval: 1,
        splitLine: { lineStyle: { color: "#21262d" } },
        axisLabel: { color: "#8b949e" },
      },
      series: [
        {
          name: "Invocations",
          type: "bar",
          data: tools.map((t) => t.invocations),
          itemStyle: { color: "#58a6ff", borderRadius: [3, 3, 0, 0] },
        },
        {
          name: "Errors",
          type: "bar",
          data: tools.map((t) => t.error_count),
          itemStyle: { color: "#f85149", borderRadius: [3, 3, 0, 0] },
        },
      ],
    });
  };

  onSettled(() => {
    if (!container) return;
    chart = echarts.init(container);
    updateChart(props.tools);
    const observer = new ResizeObserver(() => chart?.resize());
    observer.observe(container);
    return () => {
      observer.disconnect();
      chart?.dispose();
      chart = undefined;
    };
  });

  createEffect(
    () => props.tools,
    (tools) => updateChart(tools),
  );

  return (
    <section class="panel">
      <h2 class="panel-title">Tool Invocations</h2>
      <Show
        when={props.tools.length > 0}
        fallback={
          <p class="empty">No tool invocations recorded in this window.</p>
        }
      >
        <div
          ref={(el) => {
            container = el;
          }}
          class="chart-container"
        />
      </Show>
    </section>
  );
}

function SessionDetailPanel(props: { sessionId: string; onClose: () => void }) {
  const detail = createMemo(() => fetchSessionDetail(props.sessionId));

  return (
    <section class="panel">
      <div class="panel-header">
        <h2 class="panel-title">Session: {props.sessionId}</h2>
        <button type="button" class="btn" onClick={props.onClose}>
          Close
        </button>
      </div>
      <Errored fallback={(err) => <p class="status-err">{fmtError(err())}</p>}>
        <Loading fallback={<p class="muted">Loading session events…</p>}>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Time</th>
                  <th>Type / Tool</th>
                  <th>Status</th>
                  <th>Duration</th>
                  <th>Tokens (in/out)</th>
                  <th>Message</th>
                </tr>
              </thead>
              <tbody>
                <For each={detail().events}>
                  {(ev) => (
                    <tr>
                      <td class="mono nowrap">
                        {fmtTime(ev.event_ts ?? ev.ingested_at)}
                      </td>
                      <td class="mono">{ev.tool ?? ev.event_type ?? "—"}</td>
                      <td>
                        <span
                          class={{
                            "status-err":
                              ev.level === "error" ||
                              ev.status === "error" ||
                              ev.status === "failed",
                          }}
                        >
                          {ev.status ?? ev.level ?? "—"}
                        </span>
                      </td>
                      <td class="mono">{fmtMs(ev.duration_ms)}</td>
                      <td class="mono">
                        {ev.input_tokens ?? 0} / {ev.output_tokens ?? 0}
                      </td>
                      <td class="msg">{ev.message ?? "—"}</td>
                    </tr>
                  )}
                </For>
              </tbody>
            </table>
          </div>
        </Loading>
      </Errored>
    </section>
  );
}

export default function App() {
  const [windowSecs, setWindowSecs] = createSignal(3600);
  const [selectedSession, setSelectedSession] = createSignal<string | null>(
    null,
  );

  const health = createMemo(() => fetchHealth());
  const summary = createMemo(() => fetchSummary(windowSecs()));
  const sessions = createMemo(() => fetchSessions(25));

  return (
    <main class="page">
      <header class="header">
        <div>
          <h1>Token Trail</h1>
          <p class="subtitle">
            Local Observability · Rust · DuckDB · SolidJS · ECharts
          </p>
        </div>
        <fieldset class="window-group" aria-label="Time window">
          <For each={WINDOWS}>
            {(w) => (
              <button
                type="button"
                class={{ btn: true, active: windowSecs() === w.secs }}
                onClick={() => setWindowSecs(w.secs)}
              >
                {w.label}
              </button>
            )}
          </For>
        </fieldset>
      </header>

      <Errored fallback={(err) => <p class="status-err">{fmtError(err())}</p>}>
        <Loading fallback={<p class="muted">Checking backend health…</p>}>
          <section class="health-bar">
            <span class="status-ok">● {health().status}</span>
            <span>v{health().version}</span>
            <span>
              {health().storage.engine} {health().storage.version}
            </span>
            <span>{health().watched_path_count} watched paths</span>
            <span>{fmtNum(health().ingestion.records_ingested)} ingested</span>
          </section>
        </Loading>
      </Errored>

      <Errored fallback={(err) => <p class="status-err">{fmtError(err())}</p>}>
        <Loading fallback={<p class="muted">Loading summary…</p>}>
          <section class="grid">
            <div class="card">
              <div class="card-label">Events</div>
              <div class="card-value">{fmtNum(summary().total_events)}</div>
            </div>
            <div class="card">
              <div class="card-label">Sessions</div>
              <div class="card-value">{fmtNum(summary().total_sessions)}</div>
            </div>
            <div class="card">
              <div class="card-label">Tool Calls</div>
              <div class="card-value">
                {fmtNum(summary().total_tool_invocations)}
              </div>
            </div>
            <div class="card">
              <div class="card-label">Errors</div>
              <div
                class={{
                  "card-value": true,
                  "status-err": summary().error_count > 0,
                }}
              >
                {fmtNum(summary().error_count)} ({fmtPct(summary().error_rate)})
              </div>
            </div>
            <div class="card">
              <div class="card-label">Tokens (in / out)</div>
              <div class="card-value">
                {fmtNum(summary().total_input_tokens)} /{" "}
                {fmtNum(summary().total_output_tokens)}
              </div>
            </div>
            <div class="card">
              <div class="card-label">Latency (p50 / p95)</div>
              <div class="card-value">
                {fmtMs(summary().latency_p50_ms)} /{" "}
                {fmtMs(summary().latency_p95_ms)}
              </div>
            </div>
          </section>
          <ToolsChart tools={summary().tools} />
        </Loading>
      </Errored>

      <section class="panel">
        <h2 class="panel-title">Recent Sessions</h2>
        <Errored
          fallback={(err) => <p class="status-err">{fmtError(err())}</p>}
        >
          <Loading fallback={<p class="muted">Loading sessions…</p>}>
            <Show
              when={sessions().length > 0}
              fallback={<p class="empty">No sessions ingested yet.</p>}
            >
              <div class="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Session ID</th>
                      <th>Events</th>
                      <th>Tokens (in / out)</th>
                      <th>Last Seen</th>
                    </tr>
                  </thead>
                  <tbody>
                    <For each={sessions()}>
                      {(s) => (
                        <tr
                          class={{
                            clickable: true,
                            selected: selectedSession() === s.session_id,
                          }}
                          onClick={() => setSelectedSession(s.session_id)}
                        >
                          <td class="mono">{s.session_id}</td>
                          <td class="mono">{fmtNum(s.event_count)}</td>
                          <td class="mono">
                            {fmtNum(s.total_input_tokens)} /{" "}
                            {fmtNum(s.total_output_tokens)}
                          </td>
                          <td class="mono nowrap">{fmtTime(s.last_seen_at)}</td>
                        </tr>
                      )}
                    </For>
                  </tbody>
                </table>
              </div>
            </Show>
          </Loading>
        </Errored>
      </section>

      <Show when={selectedSession()}>
        {(id) => (
          <SessionDetailPanel
            sessionId={id()}
            onClose={() => setSelectedSession(null)}
          />
        )}
      </Show>
    </main>
  );
}
