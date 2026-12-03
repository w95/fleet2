import { useCallback, useState } from "react";
import { usePolling } from "../hooks/usePolling";
import { fetchDashboard, pausePool, resumePool, type DashboardData } from "../lib/api";
import Card from "../components/Card";

export default function Dashboard() {
  const fetcher = useCallback(() => fetchDashboard(), []);
  const { data, error, loading, refresh } = usePolling<DashboardData>(fetcher);
  const [toggling, setToggling] = useState(false);

  const handleTogglePool = async () => {
    if (!data) return;
    setToggling(true);
    try {
      if (data.pool.paused) {
        await resumePool();
      } else {
        await pausePool();
      }
      refresh();
    } catch (err: any) {
      alert(err.message);
    } finally {
      setToggling(false);
    }
  };

  if (loading) return <p className="text-gray-400">Loading...</p>;
  if (error) return <p className="text-red-400">Error: {error}</p>;
  if (!data) return null;

  const { pool } = data;

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-2xl font-bold">Dashboard</h1>
        <button
          onClick={handleTogglePool}
          disabled={toggling}
          className={`px-4 py-2 rounded text-sm font-medium disabled:opacity-50 disabled:cursor-not-allowed ${
            pool.paused
              ? "bg-green-600 hover:bg-green-700 text-white"
              : "bg-red-600 hover:bg-red-700 text-white"
          }`}
        >
          {toggling ? (pool.paused ? "Resuming..." : "Pausing...") : (pool.paused ? "Resume Pool" : "Pause Pool")}
        </button>
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6">
        <Card title="Total Machines" value={pool.total} />
        <Card title="Hot (Ready)" value={pool.hot} />
        <Card title="Cold (Stopped)" value={pool.cold} />
        <Card title="Assigned" value={pool.assigned} />
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6">
        <Card title="Active Sessions" value={data.active_sessions} />
        <Card title="Sessions Today" value={data.total_sessions_today} />
        <Card
          title="Avg Boot Time"
          value={data.avg_boot_time_ms ? `${Math.round(data.avg_boot_time_ms)}ms` : "N/A"}
        />
        <Card
          title="Pool Status"
          value={pool.paused ? "Paused" : "Active"}
          className={pool.paused ? "border-red-500/30" : "border-green-500/30"}
        />
      </div>

      <div className="grid grid-cols-2 md:grid-cols-5 gap-4">
        <Card title="Provisioning" value={pool.provisioning} />
        <Card title="Starting" value={pool.starting} />
        <Card title="Stopping" value={pool.stopping} />
        <Card title="Destroy Queue" value={pool.destroy_queue} />
        <Card title="Destroying" value={pool.destroying} />
      </div>
    </div>
  );
}
