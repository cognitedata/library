import path from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { type Plugin, defineConfig } from "vite";

import { manifestCspPlugin, mkcertPlugin } from "@cognite/app-sdk/vite";

// Opens Fusion under each project's own app id (the SDK's fusionOpenPlugin only knows one).
import { fusionDevUrlPlugin } from "./scripts/lib/fusion-dev-url.mjs";

/**
 * Vendor code-splitting (never-blank design, Layer 1 — see split_blueprint_bundle plan).
 *
 * The deployed app was one ~4.5 MB entry chunk; app-hosting stalled/truncated that single
 * transfer, which surfaced as a silent white screen (the entry never finished parsing). This
 * keeps every vendor chunk small by construction:
 *   - Packages that are only reached via dynamic `import()` (exceljs, pdf-lib, shiki — see
 *     their call sites for the lazy-loading) are deliberately
 *     left unassigned here, so Rollup keeps them as independent, on-demand chunks. Naming them
 *     in a group would merge them back into an eagerly-loaded chunk and undo that work.
 *   - A handful of large, always-eager libraries get their own named chunk so they load in
 *     parallel instead of bloating the entry.
 *   - Everything else eager in node_modules falls into a single stable "vendor" chunk. A
 *     naive per-package hash bucketer was tried and rejected here: splitting interdependent
 *     vendor packages across independent buckets by hash (with no awareness of the actual
 *     import graph) produced circular chunk dependencies and duplicated modules across
 *     buckets — net bigger and slower than the original monolith. One catch-all bucket for the
 *     long tail is simple, cannot be circular with itself, and still keeps it out of the
 *     entry/app chunk.
 * `chunkSizeWarningLimit` below is a build-log signal only — it does not fail the build.
 *
 * IMPORTANT — a "Circular chunk" build warning is NOT just cosmetic here: an earlier version of
 * this config gave `@cognite/cogs.js` (whose own dependency tree, e.g. `@mui/x-date-pickers`,
 * lands in the "vendor" catch-all) its own named chunk. Rollup logged "Circular chunk:
 * cognite-vendor -> vendor -> cognite-vendor", and in production this was a live
 * `ReferenceError: Cannot access '...' before initialization` inside cognite-vendor's chunk —
 * a real TDZ crash from the two chunks' mutual init order, not a benign warning. Confirmed via
 * Playwright against the deployed draft. Only carve out an explicit vendor group whose own
 * `package.json#dependencies` (checked directly, not guessed) prove it has zero deps outside
 * the group — react/react-dom/scheduler (only depend on loose-envify/js-tokens) and konva /
 * pdfjs-dist (zero deps) are the only ones verified safe. Do not add another named group
 * without doing the same check and confirming zero "Circular chunk" warnings after.
 */
// Every package here is reached ONLY through a dynamic import() (see loadWorkbook() in
// parseRulesSpreadsheet.ts, ornate.ts's download(), markdownToPdf.ts, highlightCode() in
// code-block.tsx). Assigning any of these — including their own transitive sub-dependencies —
// to a named chunk here would force Rollup to merge them into that chunk's eager consumers,
// undoing the lazy-loading. This must include
// the full dependency tree of each on-demand package, not just its own name, since Rollup's
// manualChunks applies per-module regardless of how deep it is in the graph (verified this the
// hard way: @shikijs/langs alone is ~7.4 MB and was silently landing back in the eager "vendor"
// chunk before these sub-packages were added).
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

// Ordered list, first match wins. Grouped by exact package name. Each group is included ONLY
// because its own `dependencies` (in its published package.json) prove it can't reach back into
// the "vendor" catch-all — see the big comment above for why that check is mandatory, not
// optional. @cognite/*, @radix-ui/*, @tanstack/*, `ai`, and the icon packages were all tried and
// removed from this list: none of them are leaf-like enough to safely isolate (they pull in
// @mui, @emotion, and other large shared dependencies that also land in "vendor"), so they now
// fall through to the catch-all "vendor" bucket like everything else.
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
    fusionDevUrlPlugin({ root: __dirname }),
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
