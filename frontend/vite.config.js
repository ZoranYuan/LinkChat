import { defineConfig } from "vite";
import vue from "@vitejs/plugin-vue";
import tailwindcss from "@tailwindcss/vite";

export default defineConfig({
  plugins: [vue(), tailwindcss()],
  server: {
    port: 5173,
    watch: {
      usePolling: true,
      interval: 200,
    },
    proxy: {
      "/api": {
        target: "http://localhost:8001",
        changeOrigin: true,
        ws: true,
      },
      "/group-agent/": {
        target: "http://dl_container:8003",
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/group-agent\//, "/api/v1/"),
      },
    },
  },
});
