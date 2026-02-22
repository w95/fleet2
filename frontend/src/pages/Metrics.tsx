import { useCallback } from "react";
import { usePolling } from "../hooks/usePolling";
import { fetchMetrics, fetchEvents, type BootMetric, type PoolEvent } from "../lib/api";

export default function Metrics() {
  const metricsFetcher = useCallback(() => fetchMetrics(), []);
  const eventsFetcher = useCallback(() => fetchEvents(), []);
  const { data: metrics, loading: mLoading } = usePolling<BootMetric[]>(metricsFetcher);
  const { data: events, loading: eLoading } = usePolling<PoolEvent[]>(eventsFetcher);

  return (
    <div>
      <h1 className="text-2xl font-bold mb-6">Metrics & Events</h1>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Boot Metrics */}
        <div>
          <h2 className="text-lg font-semibold mb-3 text-gray-200">Boot Times</h2>
          {mLoading && <p className="text-gray-400">Loading...</p>}
          {metrics && (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-gray-800 text-gray-400">
                    <th className="text-left py-2 px-3">Machine</th>
                    <th className="text-left py-2 px-3">Region</th>
                    <th className="text-left py-2 px-3">Boot Time</th>
                    <th className="text-left py-2 px-3">When</th>
                  </tr>
                </thead>
                <tbody>
                  {metrics.map((m) => (
                    <tr key={m.id} className="border-b border-gray-800/50">
                      <td className="py-2 px-3 font-mono text-xs">{m.machine_id}</td>
                      <td className="py-2 px-3">{m.region}</td>
                      <td className="py-2 px-3">
                        {m.total_ms ? `${m.total_ms}ms` : "-"}
                      </td>
                      <td className="py-2 px-3 text-gray-400">
                        {new Date(m.created_at).toLocaleString()}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {metrics.length === 0 && (
                <p className="text-center text-gray-500 py-4">No boot metrics</p>
              )}
            </div>
          )}
        </div>

        {/* Events */}
        <div>
          <h2 className="text-lg font-semibold mb-3 text-gray-200">Recent Events</h2>
          {eLoading && <p className="text-gray-400">Loading...</p>}
          {events && (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-gray-800 text-gray-400">
                    <th className="text-left py-2 px-3">Type</th>
                    <th className="text-left py-2 px-3">Machine</th>
                    <th className="text-left py-2 px-3">Details</th>
                    <th className="text-left py-2 px-3">When</th>
                  </tr>
                </thead>
                <tbody>
                  {events.map((e) => (
                    <tr key={e.id} className="border-b border-gray-800/50">
                      <td className="py-2 px-3 text-xs font-medium">{e.event_type}</td>
                      <td className="py-2 px-3 font-mono text-xs">
                        {e.machine_id || "-"}
                      </td>
                      <td className="py-2 px-3 text-xs text-gray-400">
                        {e.details || "-"}
                      </td>
                      <td className="py-2 px-3 text-gray-400 text-xs">
                        {new Date(e.created_at).toLocaleString()}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {events.length === 0 && (
                <p className="text-center text-gray-500 py-4">No events</p>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
