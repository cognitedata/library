import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
	testDir: "./e2e",
	use: {
		baseURL: "https://127.0.0.1:3001",
		ignoreHTTPSErrors: true,
	},
	projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
	webServer: {
		command: "npm run dev -- --host 127.0.0.1 --strictPort",
		url: "https://127.0.0.1:3001",
		ignoreHTTPSErrors: true,
		reuseExistingServer: !process.env.CI,
		timeout: 120_000,
	},
});
