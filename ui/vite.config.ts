import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// `npm run dev` proxies API calls to a running dfserver (or Envoy).
const api = process.env.DF_ADDRESS ?? "http://localhost:7233";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: { "/durableflow.v1.WorkflowService": { target: api, changeOrigin: true } },
  },
});
