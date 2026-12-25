import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  build: {
    chunkSizeWarningLimit: 1000,
    rollupOptions: {
      output: {
        manualChunks(id: string) {
          const normalized = id.replace(/\\/g, "/");
          if (!normalized.includes("/node_modules/")) {
            return undefined;
          }
          if (
            /\/node_modules\/(react|react-dom|scheduler|react-router|react-router-dom)\//.test(
              normalized
            )
          ) {
            return "vendor-react";
          }
          if (
            /\/node_modules\/(antd|@ant-design|@rc-component|rc-[^/]+|@ctrl\/tinycolor|async-validator)\//.test(
              normalized
            )
          ) {
            return "vendor-antd";
          }
          if (/\/node_modules\/(@tanstack|axios)\//.test(normalized)) {
            return "vendor-query";
          }
          if (/\/node_modules\/dayjs\//.test(normalized)) {
            return "vendor-dayjs";
          }
          return undefined;
        },
      },
    },
  },
  server: {
    port: 3000,
    proxy: {
      "/api": {
        target: "http://localhost:8000",
        changeOrigin: true,
      },
    },
  },
});
