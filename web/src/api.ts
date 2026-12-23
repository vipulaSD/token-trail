export interface HealthResponse {
  status: string;
  version: string;
  storage: {
    engine: string;
    version: string;
  };
  watched_path_count: number;
  ingestion: {
    files_processed: number;
    records_ingested: number;
    bytes_read: number;
    parse_errors: number;
    dropped_events: number;
  };
}

export interface ToolSummary {
  tool: string;
  invocations: number;
  error_count: number;
  error_rate: number;
  p50_latency_ms: number | null;
  p95_latency_ms: number | null;
}

export interface SummaryReport {
  window_secs: number;
  total_events: number;
  total_sessions: number;
  total_tool_invocations: number;
  error_count: number;
  error_rate: number;
  total_input_tokens: number;
  total_output_tokens: number;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  tools: ToolSummary[];
}

export async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Request failed (${res.status}): ${url}`);
  }
  return res.json() as Promise<T>;
}

export function fetchHealth(): Promise<HealthResponse> {
  return fetchJson<HealthResponse>("/api/health");
}

export function fetchSummary(windowSecs: number): Promise<SummaryReport> {
  return fetchJson<SummaryReport>(`/api/summary?window_secs=${windowSecs}`);
}
