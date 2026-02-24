import { useCallback, useState, useEffect } from "react";
import { usePolling } from "../hooks/usePolling";
import {
  fetchSessions,
  adminCreateSession,
  adminDeleteSession,
  type SessionData,
} from "../lib/api";
import StatusBadge from "../components/StatusBadge";

function parseUTC(dt: string): number {
  return new Date(dt.endsWith("Z") ? dt : dt + "Z").getTime();
}

function formatCountdown(expiresAt: string): string {
  const diff = parseUTC(expiresAt) - Date.now();
  if (diff <= 0) return "expired";
  const h = Math.floor(diff / 3_600_000);
  const m = Math.floor((diff % 3_600_000) / 60_000);
  const s = Math.floor((diff % 60_000) / 1_000);
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

function Countdown({ expiresAt }: { expiresAt: string }) {
  const [label, setLabel] = useState(() => formatCountdown(expiresAt));
  useEffect(() => {
    const id = setInterval(() => setLabel(formatCountdown(expiresAt)), 1000);
    return () => clearInterval(id);
  }, [expiresAt]);
  const isLow = parseUTC(expiresAt) - Date.now() < 60_000;
  return <span className={isLow ? "text-red-400" : "text-gray-400"}>{label}</span>;
}

export default function Sessions() {
  const [filter, setFilter] = useState<string>("");
  const fetcher = useCallback(() => fetchSessions(filter || undefined), [filter]);
  const { data, error, loading, refresh } = usePolling<SessionData[]>(fetcher);

  const handleCreate = async () => {
    try {
      await adminCreateSession();
      refresh();
    } catch (err: any) {
      alert(err.message);
    }
  };

  const handleDelete = async (id: string) => {
    try {
      await adminDeleteSession(id);
      refresh();
    } catch (err: any) {
      alert(err.message);
    }
  };

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-2xl font-bold">Sessions</h1>
        <div className="flex gap-3">
          <select
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            className="bg-gray-800 border border-gray-700 rounded px-3 py-1.5 text-sm text-gray-200"
          >
            <option value="">All</option>
            <option value="live">Live</option>
            <option value="released">Released</option>
            <option value="expired">Expired</option>
            <option value="lost">Lost</option>
          </select>
          <button
            onClick={handleCreate}
            className="px-4 py-1.5 bg-blue-600 text-white rounded text-sm hover:bg-blue-700"
          >
            Create Session
          </button>
        </div>
      </div>

      {loading && <p className="text-gray-400">Loading...</p>}
      {error && <p className="text-red-400">Error: {error}</p>}

      {data && (
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b border-gray-800 text-gray-400">
                <th className="text-left py-2 px-3">ID</th>
                <th className="text-left py-2 px-3">Status</th>
                <th className="text-left py-2 px-3">Machine</th>
                <th className="text-left py-2 px-3">TTL</th>
                <th className="text-left py-2 px-3">Created</th>
                <th className="text-left py-2 px-3">Expires</th>
                <th className="text-left py-2 px-3">Proxy</th>
                <th className="text-left py-2 px-3">Actions</th>
              </tr>
            </thead>
            <tbody>
              {data.map((s) => (
                <tr key={s.id} className="border-b border-gray-800/50 hover:bg-gray-900/50">
                  <td className="py-2 px-3 font-mono text-xs">{s.id}</td>
                  <td className="py-2 px-3">
                    <StatusBadge status={s.status} />
                  </td>
                  <td className="py-2 px-3 font-mono text-xs">{s.machine_id || "-"}</td>
                  <td className="py-2 px-3">{s.ttl}s</td>
                  <td className="py-2 px-3 text-gray-400">
                    {new Date(s.created_at).toLocaleString()}
                  </td>
                  <td className="py-2 px-3">
                    {s.expires_at ? (
                      parseUTC(s.expires_at) > Date.now() ? (
                        <Countdown expiresAt={s.expires_at} />
                      ) : (
                        <span className="text-gray-400">{new Date(parseUTC(s.expires_at)).toLocaleString()}</span>
                      )
                    ) : <span className="text-gray-600">-</span>}
                  </td>
                  <td className="py-2 px-3">
                    {s.proxy_url ? (
                      <a
                        href={s.proxy_url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="text-blue-400 hover:text-blue-300 text-xs underline"
                      >
                        Open
                      </a>
                    ) : (
                      <span className="text-gray-600">-</span>
                    )}
                  </td>
                  <td className="py-2 px-3">
                    {s.status === "live" && (
                      <button
                        onClick={() => handleDelete(s.id)}
                        className="px-2 py-1 text-xs bg-red-600/20 text-red-400 rounded hover:bg-red-600/30"
                      >
                        Release
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {data.length === 0 && (
            <p className="text-center text-gray-500 py-8">No sessions found</p>
          )}
        </div>
      )}
    </div>
  );
}
