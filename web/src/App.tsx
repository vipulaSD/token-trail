import * as echarts from "echarts";
import { createMemo, Errored, Loading, onSettled } from "solid-js";

interface HealthResponse {
  status: string;
  version: string;
  storage: {
    engine: string;
    version: string;
  };
  watched_path_count: number;
}

async function fetchHealth(): Promise<HealthResponse> {
  const res = await fetch("/api/health");
  if (!res.ok) {
    throw new Error(`Health check failed (${res.status})`);
  }
  return res.json() as Promise<HealthResponse>;
}

function formatError(err: unknown): string {
  return err instanceof Error ? err.message : "Backend unavailable";
}

function ActivityChart() {
  let container: HTMLDivElement | undefined;

  onSettled(() => {
    if (!container) return;
    const chart = echarts.init(container);
    chart.setOption({
      backgroundColor: "transparent",
      tooltip: { trigger: "axis" },
      grid: { left: 40, right: 20, top: 24, bottom: 28 },
      xAxis: {
        type: "category",
        data: ["T-5m", "T-4m", "T-3m", "T-2m", "T-1m", "Now"],
        axisLine: { lineStyle: { color: "#30363d" } },
        axisLabel: { color: "#8b949e" },
      },
      yAxis: {
        type: "value",
        splitLine: { lineStyle: { color: "#21262d" } },
        axisLabel: { color: "#8b949e" },
      },
      series: [
        {
          name: "Events/min",
          type: "line",
          smooth: true,
          data: [0, 0, 0, 0, 0, 0],
          lineStyle: { color: "#58a6ff", width: 2 },
          itemStyle: { color: "#58a6ff" },
          areaStyle: { color: "rgba(88, 166, 255, 0.14)" },
        },
      ],
    });

    const observer = new ResizeObserver(() => {
      chart.resize();
    });
    observer.observe(container);

    return () => {
      observer.disconnect();
      chart.dispose();
    };
  });

  return (
    <section class="chart-panel">
      <h2 class="chart-title">
        Sample Event Throughput — awaiting live ingestion adapters
      </h2>
      <div
        ref={(el) => {
          container = el;
        }}
        class="chart-container"
      />
    </section>
  );
}

export default function App() {
  const health = createMemo(() => fetchHealth());

  return (
    <main class="page">
      <header class="header">
        <div>
          <h1>Token Trail</h1>
          <p class="subtitle">
            Local Observability · Rust · DuckDB · SolidJS · ECharts
          </p>
        </div>
      </header>

      <Errored
        fallback={(err) => (
          <div class="card">
            <div class="card-label">Service Status</div>
            <div class="card-value status-err">{formatError(err())}</div>
          </div>
        )}
      >
        <Loading fallback={<p class="subtitle">Checking backend health…</p>}>
          <section class="grid">
            <div class="card">
              <div class="card-label">Service Status</div>
              <div class="card-value status-ok">{health().status}</div>
            </div>
            <div class="card">
              <div class="card-label">Binary Version</div>
              <div class="card-value">v{health().version}</div>
            </div>
            <div class="card">
              <div class="card-label">Storage Engine</div>
              <div class="card-value">
                {health().storage.engine} ({health().storage.version})
              </div>
            </div>
            <div class="card">
              <div class="card-label">Watched Paths</div>
              <div class="card-value">{health().watched_path_count}</div>
            </div>
          </section>
        </Loading>
      </Errored>

      <ActivityChart />
    </main>
  );
}
