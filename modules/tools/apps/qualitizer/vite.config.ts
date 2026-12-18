import path from "node:path";
import { fusionOpenPlugin, manifestCspPlugin, mkcertPlugin } from "@cognite/app-sdk/vite";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig, loadEnv } from "vite";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const isStandalone = env.VITE_STANDALONE === "true";

  return {
    base: "./",
    plugins: [
      // manifestCspPlugin() must stay first: its middleware sets the CSP header before any HTML.
      ...(isStandalone ? [] : [manifestCspPlugin()]),
      react(),
      ...(isStandalone ? [] : [mkcertPlugin(), fusionOpenPlugin()]),
      tailwindcss(),
    ],
    envPrefix: ["VITE_"],
    define: {
      "import.meta.env.CDF_PROJECT": JSON.stringify(env.CDF_PROJECT),
      "import.meta.env.CDF_URL": JSON.stringify(env.CDF_URL),
      "import.meta.env.IDP_TENANT_ID": JSON.stringify(env.IDP_TENANT_ID),
      "import.meta.env.IDP_CLIENT_ID": JSON.stringify(env.IDP_CLIENT_ID),
      "import.meta.env.IDP_SCOPES": JSON.stringify(env.IDP_SCOPES),
      "import.meta.env.CDF_PROXY_URL": JSON.stringify(env.CDF_PROXY_URL),
      "import.meta.env.CDF_BROWSER_URL": JSON.stringify(env.CDF_BROWSER_URL ?? ""),
    },
    resolve: {
      alias: {
        "@": path.resolve(__dirname, "./src"),
      },
    },
    server: {
      port: 4242,
    },
    worker: {
      format: "es",
    },
    build: {
      chunkSizeWarningLimit: 2500,
    },
  };
});
