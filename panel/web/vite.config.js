import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Geliştirmede (npm run dev) API ve WebSocket, compose'daki panel-api'ye yönlenir.
// Derlenen dist/ ise panel-api tarafından aynı porttan sunulur.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://127.0.0.1:8001",
      "/ws": { target: "ws://127.0.0.1:8001", ws: true },
    },
  },
});
