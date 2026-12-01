/**
 * API client for the Fleet control plane.
 */

const API_BASE = "";

function getHeaders(): HeadersInit {
  const token = localStorage.getItem("admin_token") || "";
  return {
    "Content-Type": "application/json",
    Authorization: `Bearer ${token}`,
  };
}

async function fetchJSON<T>(url: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(`${API_BASE}${url}`, {
    ...init,
    headers: { ...getHeaders(), ...init?.headers },
  });
  if (!resp.ok) {
    const text = await resp.text();
    if (resp.status === 401 || resp.status === 403) {
      localStorage.removeItem("admin_token");
      window.location.reload();
    }
    throw new Error(`API error ${resp.status}: ${text}`);
  }
  return resp.json();
}

// Dashboard
export interface PoolStatus {
  total: number;
  cold: number;
  starting: number;
  hot: number;
  assigned: number;
  stopping: number;
  destroy_queue: number;
  destroying: number;
  provisioning: number;
  paused: boolean;
}

export interface DashboardData {
  pool: PoolStatus;
  active_sessions: number;
  total_sessions_today: number;
  avg_boot_time_ms: number | null;
}

export function fetchDashboard() {
  return fetchJSON<DashboardData>("/api/ui/dashboard");
}

// Machines
export interface MachineData {
  id: string;
  pool: string;
  fly_app: string;
  region: string;
  size: string;
  image: string;
  ip: string | null;
  created_at: string;
  destroyed_at: string | null;
  session_id: string | null;
  cost_cents: number | null;
}

export function fetchMachines(pool?: string) {
  const q = pool ? `?pool=${pool}` : "";
  return fetchJSON<MachineData[]>(`/api/ui/machines${q}`);
}

export function stopMachine(id: string) {
  return fetchJSON(`/api/ui/machines/${id}/stop`, { method: "POST" });
}

export function startMachine(id: string) {
  return fetchJSON(`/api/ui/machines/${id}/start`, { method: "POST" });
}

export function destroyMachine(id: string) {
  return fetchJSON(`/api/ui/machines/${id}`, { method: "DELETE" });
}

// Sessions
export interface SessionData {
  id: string;
  status: string;
  machine_id: string | null;
  websocket_url: string | null;
  viewer_url: string | null;
  proxy_url: string | null;
  ttl: number;
  created_at: string;
  started_at: string | null;
  expires_at: string | null;
  released_at: string | null;
  release_reason: string | null;
}

export function fetchSessions(status?: string) {
  const q = status ? `?status=${status}` : "";
  return fetchJSON<SessionData[]>(`/api/ui/sessions${q}`);
}

export function adminCreateSession() {
  return fetchJSON("/api/ui/sessions/create", { method: "POST" });
}

export function adminDeleteSession(id: string) {
  return fetchJSON(`/api/ui/sessions/${id}`, { method: "DELETE" });
}

// Metrics
export interface BootMetric {
  id: number;
  machine_id: string;
  region: string;
  start_requested_at: string;
  started_at: string | null;
  health_ok_at: string | null;
  total_ms: number | null;
  created_at: string;
}

export function fetchMetrics() {
  return fetchJSON<BootMetric[]>("/api/ui/metrics");
}

// Events
export interface PoolEvent {
  id: number;
  event_type: string;
  machine_id: string | null;
  session_id: string | null;
  details: string | null;
  created_at: string;
}

export function fetchEvents() {
  return fetchJSON<PoolEvent[]>("/api/ui/events");
}

// Analytics
export interface CostAnalytics {
  total_cost_cents: number;
  machine_count: number;
  avg_cost_cents: number;
  costs_by_day: { day: string; cost_cents: number; machine_count: number }[];
}

export interface SessionAnalytics {
  total_sessions: number;
  active_sessions: number;
  avg_duration_seconds: number;
  sessions_by_day: { day: string; count: number }[];
}

export function fetchCostAnalytics(days = 30) {
  return fetchJSON<CostAnalytics>(`/api/ui/analytics/costs?days=${days}`);
}

export function fetchSessionAnalytics(days = 30) {
  return fetchJSON<SessionAnalytics>(`/api/ui/analytics/sessions?days=${days}`);
}

// Pool control
export function pausePool() {
  return fetchJSON("/api/ui/pool/stop", { method: "POST" });
}

export function resumePool() {
  return fetchJSON("/api/ui/pool/start", { method: "POST" });
}
