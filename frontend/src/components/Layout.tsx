import { NavLink, Outlet } from "react-router-dom";
import { useState, useEffect, FormEvent } from "react";
import { fetchDashboard } from "../lib/api";

const navItems = [
  { to: "/", label: "Dashboard" },
  { to: "/machines", label: "Machines" },
  { to: "/sessions", label: "Sessions" },
  { to: "/metrics", label: "Metrics" },
  { to: "/analytics", label: "Analytics" },
];

function LoginScreen({
  onLogin,
}: {
  onLogin: (token: string) => void;
}) {
  const [token, setToken] = useState("");
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!token.trim()) {
      setError("Token is required");
      return;
    }
    setLoading(true);
    setError("");

    // Temporarily set the token so the API client picks it up
    localStorage.setItem("admin_token", token.trim());
    try {
      await fetchDashboard();
      onLogin(token.trim());
    } catch (err: any) {
      localStorage.removeItem("admin_token");
      if (err.message?.includes("401") || err.message?.includes("403")) {
        setError("Invalid admin token");
      } else {
        setError(err.message || "Connection failed");
      }
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="min-h-screen bg-gray-950 flex items-center justify-center">
      <div className="bg-gray-900 border border-gray-800 rounded-lg p-8 w-full max-w-sm">
        <h1 className="text-xl font-bold text-white mb-1">Fleet</h1>
        <p className="text-sm text-gray-400 mb-6">Enter your admin token to continue.</p>
        <form onSubmit={handleSubmit}>
          <input
            type="password"
            placeholder="Admin token"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            autoFocus
            className="w-full bg-gray-800 border border-gray-700 rounded px-3 py-2 text-sm text-gray-200 placeholder-gray-500 focus:outline-none focus:border-blue-500 mb-3"
          />
          {error && <p className="text-red-400 text-sm mb-3">{error}</p>}
          <button
            type="submit"
            disabled={loading}
            className="w-full bg-blue-600 hover:bg-blue-700 disabled:opacity-50 text-white rounded px-3 py-2 text-sm font-medium"
          >
            {loading ? "Verifying..." : "Sign in"}
          </button>
        </form>
      </div>
    </div>
  );
}

export default function Layout() {
  const [authenticated, setAuthenticated] = useState(
    () => !!localStorage.getItem("admin_token")
  );

  const handleLogin = (token: string) => {
    localStorage.setItem("admin_token", token);
    setAuthenticated(true);
  };

  const handleLogout = () => {
    localStorage.removeItem("admin_token");
    setAuthenticated(false);
  };

  if (!authenticated) {
    return <LoginScreen onLogin={handleLogin} />;
  }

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
          <button
            onClick={handleLogout}
            className="text-sm text-gray-400 hover:text-white"
          >
            Sign out
          </button>
        </div>
      </nav>
      <main className="mx-auto max-w-7xl px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
