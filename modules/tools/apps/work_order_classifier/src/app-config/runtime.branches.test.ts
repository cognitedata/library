import { describe, expect, it } from "vitest";
import shipped from "../testing/shippedAppConfig.json";
import type { AppConfig } from "./appConfig";
import { clearAppConfig, getAppConfig, setAppConfig } from "./runtime";

describe("runtime", () => {
	it("throws before config is loaded and returns it afterwards", () => {
		clearAppConfig();
		expect(() => getAppConfig()).toThrow(/not loaded/);
		setAppConfig(shipped as AppConfig);
		expect(getAppConfig().agent.name).toBeTruthy();
	});
});
