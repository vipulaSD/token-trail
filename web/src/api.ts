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

export interface SessionSummary {
  session_id: string;
  source_path: string;
  first_seen_at: string;
  last_seen_at: string;
  event_count: number;
  total_input_tokens: number;
  total_output_tokens: number;
}

export interface EventDetail {
  event_id: number;
  source_path: string;
  file_offset: number;
  ingested_at: string;
  event_ts: string | null;
  session_id: string | null;
  event_type: string | null;
  level: string | null;
  status: string | null;
  tool: string | null;
  duration_ms: number | null;
  exit_code: number | null;
  input_tokens: number | null;
  output_tokens: number | null;
  message: string | null;
}

export interface SessionDetail {
  session: SessionSummary;
  events: EventDetail[];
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

export function fetchSessions(limit = 25): Promise<SessionSummary[]> {
  return fetchJson<SessionSummary[]>(`/api/sessions?limit=${limit}&offset=0`);
}

export function fetchSessionDetail(
  sessionId: string,
  limit = 100,
): Promise<SessionDetail> {
  const id = encodeURIComponent(sessionId);
  return fetchJson<SessionDetail>(
    `/api/sessions/${id}?limit=${limit}&offset=0`,
  );
}
