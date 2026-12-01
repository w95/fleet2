import { useCallback, useState } from "react";
import { usePolling } from "../hooks/usePolling";
import {
  fetchMachines,
  stopMachine,
  startMachine,
  destroyMachine,
  type MachineData,
} from "../lib/api";
import StatusBadge from "../components/StatusBadge";

export default function Machines() {
  const [filter, setFilter] = useState<string>("");
  const [busyId, setBusyId] = useState<string | null>(null);
  const fetcher = useCallback(() => fetchMachines(filter || undefined), [filter]);
  const { data, error, loading, refresh } = usePolling<MachineData[]>(fetcher);

  const handleAction = async (action: string, id: string) => {
    try {
      if (action === "destroy") {
        if (!confirm(`Destroy machine ${id}?`)) return;
      }
      setBusyId(id);
      if (action === "stop") await stopMachine(id);
      else if (action === "start") await startMachine(id);
      else if (action === "destroy") await destroyMachine(id);
      refresh();
    } catch (err: any) {
      alert(err.message);
    } finally {
      setBusyId(null);
    }
  };

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-2xl font-bold">Machines</h1>
        <select
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          className="bg-gray-800 border border-gray-700 rounded px-3 py-1.5 text-sm text-gray-200"
        >
          <option value="">All</option>
          <option value="provisioning">Provisioning</option>
          <option value="hot">Hot</option>
          <option value="cold">Cold</option>
          <option value="assigned">Assigned</option>
          <option value="starting">Starting</option>
          <option value="stopping">Stopping</option>
          <option value="destroy_queue">Destroy Queue</option>
          <option value="destroying">Destroying</option>
        </select>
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
                <th className="text-left py-2 px-3">Region</th>
                <th className="text-left py-2 px-3">IP</th>
                <th className="text-left py-2 px-3">Session</th>
                <th className="text-left py-2 px-3">Created</th>
                <th className="text-left py-2 px-3">Actions</th>
              </tr>
            </thead>
            <tbody>
              {data.map((m) => (
                <tr key={m.id} className="border-b border-gray-800/50 hover:bg-gray-900/50">
                  <td className="py-2 px-3 font-mono text-xs">{m.id}</td>
                  <td className="py-2 px-3">
                    <StatusBadge status={m.pool} />
                  </td>
                  <td className="py-2 px-3">{m.region}</td>
                  <td className="py-2 px-3 font-mono text-xs">{m.ip || "-"}</td>
                  <td className="py-2 px-3 font-mono text-xs">{m.session_id || "-"}</td>
                  <td className="py-2 px-3 text-gray-400">
                    {new Date(m.created_at).toLocaleString()}
                  </td>
                  <td className="py-2 px-3">
                    <div className="flex gap-1">
                      {m.pool === "cold" && (
                        <button
                          onClick={() => handleAction("start", m.id)}
                          disabled={busyId === m.id}
                          className="px-2 py-1 text-xs bg-green-600/20 text-green-400 rounded hover:bg-green-600/30 disabled:opacity-50 disabled:cursor-not-allowed"
                        >
                          {busyId === m.id ? "Starting..." : "Start"}
                        </button>
                      )}
                      {(m.pool === "hot" || m.pool === "assigned") && (
                        <button
                          onClick={() => handleAction("stop", m.id)}
                          disabled={busyId === m.id}
                          className="px-2 py-1 text-xs bg-yellow-600/20 text-yellow-400 rounded hover:bg-yellow-600/30 disabled:opacity-50 disabled:cursor-not-allowed"
                        >
                          {busyId === m.id ? "Stopping..." : "Stop"}
                        </button>
                      )}
                      {m.pool !== "destroy_queue" && m.pool !== "destroying" && m.pool !== "destroyed" && (
                        <button
                          onClick={() => handleAction("destroy", m.id)}
                          disabled={busyId === m.id}
                          className="px-2 py-1 text-xs bg-red-600/20 text-red-400 rounded hover:bg-red-600/30 disabled:opacity-50 disabled:cursor-not-allowed"
                        >
                          {busyId === m.id ? "Destroying..." : "Destroy"}
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {data.length === 0 && (
            <p className="text-center text-gray-500 py-8">No machines found</p>
          )}
        </div>
      )}
    </div>
  );
}
