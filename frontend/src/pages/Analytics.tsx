import { useCallback, useState } from "react";
import { usePolling } from "../hooks/usePolling";
import {
  fetchCostAnalytics,
  fetchSessionAnalytics,
  type CostAnalytics,
  type SessionAnalytics,
} from "../lib/api";
import Card from "../components/Card";

export default function Analytics() {
  const [days, setDays] = useState(30);
  const costFetcher = useCallback(() => fetchCostAnalytics(days), [days]);
  const sessionFetcher = useCallback(() => fetchSessionAnalytics(days), [days]);

  const { data: costs, loading: cLoading } = usePolling<CostAnalytics>(costFetcher, 30000);
  const { data: sessions, loading: sLoading } = usePolling<SessionAnalytics>(
    sessionFetcher,
    30000
  );

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-2xl font-bold">Analytics</h1>
        <select
          value={days}
          onChange={(e) => setDays(Number(e.target.value))}
          className="bg-gray-800 border border-gray-700 rounded px-3 py-1.5 text-sm text-gray-200"
        >
          <option value={7}>Last 7 days</option>
          <option value={30}>Last 30 days</option>
          <option value={90}>Last 90 days</option>
        </select>
      </div>

      {(cLoading || sLoading) && <p className="text-gray-400">Loading...</p>}

      {/* Cost analytics */}
      {costs && (
        <div className="mb-8">
          <h2 className="text-lg font-semibold mb-3 text-gray-200">Costs</h2>
          <div className="grid grid-cols-2 md:grid-cols-3 gap-4 mb-4">
            <Card
              title="Total Cost"
              value={`$${(costs.total_cost_cents / 100).toFixed(2)}`}
            />
            <Card title="Machines Destroyed" value={costs.machine_count} />
            <Card
              title="Avg Cost/Machine"
              value={`$${(costs.avg_cost_cents / 100).toFixed(2)}`}
            />
          </div>

          {costs.costs_by_day.length > 0 && (
            <div className="bg-gray-900 border border-gray-800 rounded-lg p-4">
              <h3 className="text-sm text-gray-400 mb-3">Daily Costs</h3>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-gray-800 text-gray-400">
                      <th className="text-left py-1 px-3">Day</th>
                      <th className="text-left py-1 px-3">Cost</th>
                      <th className="text-left py-1 px-3">Machines</th>
                    </tr>
                  </thead>
                  <tbody>
                    {costs.costs_by_day.map((d) => (
                      <tr key={d.day} className="border-b border-gray-800/50">
                        <td className="py-1 px-3">{d.day}</td>
                        <td className="py-1 px-3">
                          ${(d.cost_cents / 100).toFixed(2)}
                        </td>
                        <td className="py-1 px-3">{d.machine_count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      )}

      {/* Session analytics */}
      {sessions && (
        <div>
          <h2 className="text-lg font-semibold mb-3 text-gray-200">Sessions</h2>
          <div className="grid grid-cols-2 md:grid-cols-3 gap-4 mb-4">
            <Card title="Total Sessions" value={sessions.total_sessions} />
            <Card title="Active Now" value={sessions.active_sessions} />
            <Card
              title="Avg Duration"
              value={`${Math.round(sessions.avg_duration_seconds)}s`}
            />
          </div>

          {sessions.sessions_by_day.length > 0 && (
            <div className="bg-gray-900 border border-gray-800 rounded-lg p-4">
              <h3 className="text-sm text-gray-400 mb-3">Daily Sessions</h3>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-gray-800 text-gray-400">
                      <th className="text-left py-1 px-3">Day</th>
                      <th className="text-left py-1 px-3">Sessions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {sessions.sessions_by_day.map((d) => (
                      <tr key={d.day} className="border-b border-gray-800/50">
                        <td className="py-1 px-3">{d.day}</td>
                        <td className="py-1 px-3">{d.count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
