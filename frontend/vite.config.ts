import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

export default defineConfig({
  plugins: [tailwindcss(), react()],
  server: {
    port: 5173,
    proxy: {
      "/api": "http://localhost:8080",
      "/sessions": {
        target: "http://localhost:8080",
        // Don't proxy browser page navigations — let Vite serve index.html
        bypass: (req) => {
          if (req.headers.accept?.includes("text/html")) return req.url;
        },
      },
      "/pool": "http://localhost:8080",
      "/health": "http://localhost:8080",
    },
  },
});
