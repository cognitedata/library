import path from "node:path";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

/**
 * Coverage measures all of `src/**` except tests, the app entry point and Vite type declarations.
 */
const coverageExclude = [
  "**/*.test.{ts,tsx}",
  "**/*.spec.{ts,tsx}",
  "src/vite-env.d.ts",
  "src/main.tsx",
];

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
      "@cognite/cogs.js": path.resolve(__dirname, "./src/test-utils/cogs-stub.tsx"),
      "@cognite/cogs-real": path.resolve(__dirname, "./src/test-utils/cogs-real-stub.tsx"),
      "@mui/base/TabsListUnstyled": path.resolve(__dirname, "./src/mui-shims/TabsListUnstyled.tsx"),
      "@mui/base/TabsUnstyled": path.resolve(__dirname, "./src/mui-shims/TabsUnstyled.tsx"),
      "@mui/base/TabUnstyled": path.resolve(__dirname, "./src/mui-shims/TabUnstyled.tsx"),
    },
  },
  test: {
    globals: true,
    environment: "happy-dom",
    setupFiles: ["./vitest.setup.ts"],
    exclude: [
      "**/node_modules/**",
      "**/dist/**",
      "scripts/**",
      ".agents/skills/**",
      ".claude/skills/**",
    ],
    pool: "threads",
    coverage: {
      provider: "v8",
      reporter: ["text", "json-summary", "json"],
      include: [
        "src/Blueprint/service/**/*.{ts,tsx}",
        "src/Blueprint/utils/pending-save/**/*.{ts,tsx}",
        "src/Blueprint/Blueprint/useRuleGroupEvaluation*.ts",
        "src/ornate/history/**/*.{ts,tsx}",
      ],
      exclude: coverageExclude,
      thresholds: {
        lines: 80,
        branches: 80,
        functions: 80,
        statements: 80,
      },
    },
  },
});
