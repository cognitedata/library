// Aura reads process.env.VITEST at import time. happy-dom does not provide process.
const globalProcess = globalThis as {
	process?: { env: Record<string, string | undefined> };
};
if (!globalProcess.process) {
	globalProcess.process = { env: {} };
}
globalProcess.process.env.VITEST ??= "true";

import "@testing-library/jest-dom/vitest";
import type { AppConfig } from "./src/app-config/appConfig";
import { setAppConfig } from "./src/app-config/runtime";
import shipped from "./src/testing/shippedAppConfig.json";

setAppConfig(shipped as AppConfig);
