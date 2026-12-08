import path from "node:path";
import {
	fusionOpenPlugin,
	manifestCspPlugin,
	mkcertPlugin,
} from "@cognite/app-sdk/vite";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
	base: "./",
	plugins: [
		// The SDK reporter is an inline <script>. Fusion production CSP is
		// script-src 'self', which blocks it. Dev server only.
		{ ...manifestCspPlugin(), apply: "serve" },
		react(),
		mkcertPlugin(),
		fusionOpenPlugin(),
		tailwindcss(),
	],
	resolve: {
		alias: {
			"@": path.resolve(import.meta.dirname, "./src"),
		},
	},
	// Use inline source maps instead of eval-based ones so the dev CSP can omit
	// 'unsafe-eval'. This has no effect on production builds.
	css: { devSourcemap: true },
	build: {
		rollupOptions: {
			output: {
				manualChunks(id) {
					const normalized = id.replaceAll("\\", "/");
					if (
						normalized.includes("/react-dom/") ||
						normalized.includes("/node_modules/react/")
					) {
						return "vendor-react";
					}
					if (
						normalized.includes("/node_modules/@cognite/sdk/") ||
						normalized.includes("/node_modules/@cognite/app-sdk/")
					) {
						return "vendor-cognite";
					}
					if (
						normalized.includes("/node_modules/@radix-ui/react-scroll-area/") ||
						normalized.includes("/node_modules/@radix-ui/react-slot/")
					) {
						return "vendor-radix";
					}
					if (
						normalized.includes("/node_modules/@tanstack/react-query/") ||
						normalized.includes("/node_modules/@tanstack/react-virtual/")
					) {
						return "vendor-query";
					}
					return undefined;
				},
			},
		},
	},
	server: {
		port: 3001,
		// Fusion (a public origin) probes https://localhost:<port>/__probe. Chrome's
		// Private Network Access check requires this header, or the probe is reported
		// as a CORS failure with no Access-Control-Allow-Origin.
		cors: true,
		headers: {
			"Access-Control-Allow-Private-Network": "true",
		},
	},
	worker: {
		format: "es",
	},
});
