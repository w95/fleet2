const colors: Record<string, string> = {
  provisioning: "bg-purple-500/20 text-purple-400 border-purple-500/30",
  hot: "bg-green-500/20 text-green-400 border-green-500/30",
  cold: "bg-blue-500/20 text-blue-400 border-blue-500/30",
  assigned: "bg-yellow-500/20 text-yellow-400 border-yellow-500/30",
  starting: "bg-cyan-500/20 text-cyan-400 border-cyan-500/30",
  stopping: "bg-orange-500/20 text-orange-400 border-orange-500/30",
  destroy_queue: "bg-red-500/20 text-red-400 border-red-500/30",
  destroying: "bg-red-500/20 text-red-300 border-red-500/30",
  destroyed: "bg-gray-500/20 text-gray-400 border-gray-500/30",
  live: "bg-green-500/20 text-green-400 border-green-500/30",
  pending: "bg-yellow-500/20 text-yellow-400 border-yellow-500/30",
  released: "bg-gray-500/20 text-gray-400 border-gray-500/30",
  expired: "bg-orange-500/20 text-orange-400 border-orange-500/30",
  lost: "bg-red-500/20 text-red-400 border-red-500/30",
};

export default function StatusBadge({ status }: { status: string }) {
  const cls = colors[status] || "bg-gray-500/20 text-gray-400 border-gray-500/30";
  return (
    <span className={`inline-block px-2 py-0.5 rounded text-xs font-medium border ${cls}`}>
      {status}
    </span>
  );
}
