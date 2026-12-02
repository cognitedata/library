import { describe, expect, it } from "vitest";
import rawConfig from "@/__mocks__/app-config.fixture.json";
import {
	getAppConfig,
	installAppConfig,
	loadAppConfig,
	resolveAppConfig,
} from "./load";

describe("load", () => {
	it("parses node properties into app config without node metadata", () => {
		const config = loadAppConfig(structuredClone(rawConfig));

		expect(config.agents.resourceServerUri).toBe("root-cause-analysis");
		expect(config).not.toHaveProperty("schemaVersion");
		expect(config).not.toHaveProperty("name");
	});

	it("returns the installed config when no override is passed", () => {
		const config = installAppConfig(loadAppConfig(structuredClone(rawConfig)));

		expect(resolveAppConfig()).toBe(config);
		expect(getAppConfig()).toBe(config);
	});

	it("prefers the override", () => {
		const override = loadAppConfig(structuredClone(rawConfig));

		expect(resolveAppConfig(override)).toBe(override);
	});

	it("throws before a config is installed", async () => {
		vi.resetModules();
		const fresh = await import("./load");

		expect(() => fresh.getAppConfig()).toThrow(/has not been loaded/);
	});
});
