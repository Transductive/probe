import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  worker: { format: "es" },
  build: {
    rollupOptions: { input: { main: "index.html", swagger: "swagger.html" } },
  },
  server: {
    proxy: {
      "/v1": "http://127.0.0.1:8080",
      "/health": "http://127.0.0.1:8080",
      "/graphql": { target: "http://127.0.0.1:8080", ws: true },
      "/docs/schema.graphql": "http://127.0.0.1:8080",
    },
  },
});
