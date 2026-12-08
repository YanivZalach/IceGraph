import { defineConfig, loadEnv } from "vite";
import mdx from "@mdx-js/rollup";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import { tanstackRouter } from "@tanstack/router-plugin/vite";
import { remarkSearchText } from "./mdxSearchText";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  return {
    plugins: [
      // Must precede react() so route-file transforms run before Babel:
      // https://tanstack.com/router/latest/docs/framework/react/routing/installation-with-vite
      tanstackRouter({ target: "react", autoCodeSplitting: false }),
      mdx({ remarkPlugins: [remarkSearchText] }),
      react({
        babel: {
          plugins: ["babel-plugin-react-compiler"],
        },
      }),
      tailwindcss(),
    ],
    base: process.env.VITE_BASE ?? "/",
    server: {
      host: true,
      port: 3000,
      warmup: {
        clientFiles: [
          "./src/main.tsx",
          "./src/pages/HomePage.jsx",
          "./src/pages/TableLayout.jsx",
          "./src/features/timeline/components/TimelinePage.tsx",
          "./src/pages/MetadataPage.tsx",
          "./src/pages/FileTreePage.tsx",
          "./src/pages/GraphPage.tsx",
        ],
      },
      allowedHosts: [
        "host.docker.internal",
        ...(env.VITE_DEV_ALLOWED_HOSTS?.split(",").map((host) => host.trim()) ??
          []),
      ],
      proxy: {
        "/api": `http://localhost:${env.VITE_DEV_BACKEND_PORT ?? "5050"}`,
        "/metrics": `http://localhost:${env.VITE_DEV_BACKEND_PORT ?? "5050"}`,
      },
    },
    build: {
      target: "chrome110",
      outDir: process.env.VITE_OUT_DIR ?? "/dist",
      emptyOutDir: true,
    },
  };
});
