import path from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { type Plugin, defineConfig } from "vite";

import { fusionOpenPlugin, manifestCspPlugin, mkcertPlugin } from "@cognite/app-sdk/vite";

/**
 * Vendor code-splitting: keep vendor chunks small and avoid circular chunk TDZ crashes.
 *   - On-demand packages (reached only via dynamic `import()`) stay unassigned so Rollup keeps
 *     them as lazy chunks. Include their full transitive dependency tree in ON_DEMAND_ONLY_PACKAGES.
 *   - Never add a named eager group without verifying its `package.json#dependencies` has zero
 *     deps outside the group and confirming zero "Circular chunk" build warnings.
 *   - Everything else eager in node_modules falls into the single "vendor" catch-all chunk.
 */
const ON_DEMAND_ONLY_PACKAGES = new Set([
  // exceljs (+ its dependency tree)
  "exceljs",
  "archiver",
  "dayjs",
  "fast-csv",
  "jszip",
  "readable-stream",
  "saxes",
  "tmp",
  "unzipper",
  "uuid",
  // pdf-lib (+ its dependency tree)
  "pdf-lib",
  "@pdf-lib/standard-fonts",
  "@pdf-lib/upng",
  "pako",
  "tslib",
  // shiki (+ its dependency tree)
  "shiki",
  "@shikijs/vscode-textmate",
  "@shikijs/core",
  "@shikijs/engine-javascript",
  "@shikijs/langs",
  "@shikijs/engine-oniguruma",
  "@shikijs/themes",
  "@shikijs/types",
]);

// Ordered list, first match wins. Only packages with zero deps outside their group.
const EAGER_VENDOR_GROUPS: Array<{ name: string; matches: (pkg: string) => boolean }> = [
  {
    name: "react-vendor",
    matches: (pkg) =>
      ["react", "react-dom", "scheduler", "loose-envify", "js-tokens"].includes(pkg),
  },
  { name: "konva-vendor", matches: (pkg) => pkg === "konva" },
  { name: "pdfjs-vendor", matches: (pkg) => pkg === "pdfjs-dist" },
];

function getNodeModulePackageName(id: string): string | null {
  const match = id.match(/node_modules\/(.+)/);
  if (!match) return null;
  const segments = match[1].split("/");
  if (segments[0].startsWith("@") && segments.length > 1) {
    return `${segments[0]}/${segments[1]}`;
  }
  return segments[0];
}

function manualChunks(id: string): string | undefined {
  const pkg = getNodeModulePackageName(id);
  if (!pkg) return undefined;
  if (ON_DEMAND_ONLY_PACKAGES.has(pkg)) return undefined;
  const explicitGroup = EAGER_VENDOR_GROUPS.find((group) => group.matches(pkg));
  if (explicitGroup) return explicitGroup.name;
  return "vendor";
}

/** Dev CSP reporter embeds manifest rules, which changes its own script-src hash and blocks itself. */
function stableDevCspReporterPlugin(): Plugin {
  const reporterTail =
    /(\}\)\(\["connect-src","img-src","font-src","frame-src","media-src","worker-src","script-src","style-src"\], )\[[\s\S]*?\]\);(<\/script>)/;
  return {
    name: "stable-dev-csp-reporter",
    transformIndexHtml: {
      order: "post",
      handler(html) {
        return html.replace(reporterTail, "$1[]);$2");
      },
    },
  };
}

export default defineConfig({
  base: "./",
  plugins: [
    manifestCspPlugin(),
    stableDevCspReporterPlugin(),
    react(),
    mkcertPlugin(),
    fusionOpenPlugin(),
    tailwindcss(),
  ],
  resolve: {
    // @cognite/app-sdk (and other deps) must use the same React instance as the app;
    // otherwise hooks like useCogniteSdk() throw: Cannot read properties of null (reading 'useContext').
    dedupe: ["react", "react-dom", "react/jsx-runtime", "react/jsx-dev-runtime"],
    alias: {
      "@": path.resolve(__dirname, "./src"),
      "@cognite/cogs.js": path.resolve(__dirname, "./src/cogs-compat/index.ts"),
      "@cognite/cogs-real": path.resolve(
        __dirname,
        "./node_modules/@cognite/cogs.js/dist/index.js"
      ),
      "@mui/base/TabsListUnstyled": path.resolve(__dirname, "./src/mui-shims/TabsListUnstyled.tsx"),
      "@mui/base/TabsUnstyled": path.resolve(__dirname, "./src/mui-shims/TabsUnstyled.tsx"),
      "@mui/base/TabUnstyled": path.resolve(__dirname, "./src/mui-shims/TabUnstyled.tsx"),
    },
  },
  server: {
    port: 3001,
  },
  worker: {
    format: "es",
  },
  define: {
    "process.env": "{}",
    global: "globalThis",
  },
  optimizeDeps: {
    include: [
      "pdfjs-dist",
      "react",
      "react-dom",
      "react/jsx-runtime",
      "react/jsx-dev-runtime",
      "@cognite/app-sdk",
    ],
    esbuildOptions: {
      define: {
        global: "globalThis",
      },
    },
  },
  build: {
    // Warning-only signal (never fails the build) that a chunk is growing large — see
    // manualChunks above for the actual small-chunk design.
    chunkSizeWarningLimit: 1200,
    commonjsOptions: {
      transformMixedEsModules: true,
    },
    rollupOptions: {
      output: {
        manualChunks,
        globals: {
          require: "undefined",
        },
      },
    },
  },
});
