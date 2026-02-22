import { NavLink, Outlet } from "react-router-dom";
import { useState, useEffect } from "react";

const navItems = [
  { to: "/", label: "Dashboard" },
  { to: "/machines", label: "Machines" },
  { to: "/sessions", label: "Sessions" },
  { to: "/metrics", label: "Metrics" },
  { to: "/analytics", label: "Analytics" },
];

export default function Layout() {
  const [token, setToken] = useState(() => localStorage.getItem("admin_token") || "");

  useEffect(() => {
    localStorage.setItem("admin_token", token);
  }, [token]);

  return (
    <div className="min-h-screen bg-gray-950">
      <nav className="border-b border-gray-800 bg-gray-900">
        <div className="mx-auto max-w-7xl px-4 py-3 flex items-center justify-between">
          <div className="flex items-center gap-6">
            <span className="text-lg font-bold text-white">Fleet</span>
            <div className="flex gap-1">
              {navItems.map((item) => (
                <NavLink
                  key={item.to}
                  to={item.to}
                  className={({ isActive }) =>
                    `px-3 py-1.5 rounded text-sm ${
                      isActive
                        ? "bg-blue-600 text-white"
                        : "text-gray-400 hover:text-white hover:bg-gray-800"
                    }`
                  }
                >
                  {item.label}
                </NavLink>
              ))}
            </div>
          </div>
          <input
            type="password"
            placeholder="Admin token"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            className="bg-gray-800 border border-gray-700 rounded px-3 py-1.5 text-sm text-gray-200 w-48 placeholder-gray-500 focus:outline-none focus:border-blue-500"
          />
        </div>
      </nav>
      <main className="mx-auto max-w-7xl px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
