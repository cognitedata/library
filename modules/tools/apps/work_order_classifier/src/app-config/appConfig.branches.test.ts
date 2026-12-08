import { describe, expect, it } from "vitest";
import shipped from "../testing/shippedAppConfig.json";
import { assertAppConfig } from "./appConfig";

describe("assertAppConfig", () => {
	it("rejects values that are not config objects", () => {
		expect(() => assertAppConfig(null)).toThrow(/missing a config object/);
		expect(() => assertAppConfig([])).toThrow(/missing a config object/);
		expect(() => assertAppConfig({})).toThrow(/missing required key/);
	});

	it("rejects a non-array sample work order list and a non-object section", () => {
		expect(() => assertAppConfig({ ...shipped, sampleWorkOrders: {} })).toThrow(
			/must be an array/
		);
		expect(() => assertAppConfig({ ...shipped, agent: [] })).toThrow(
			/must be an object/
		);
	});

	it("rejects a section that is missing a nested key", () => {
		const agent = { ...shipped.agent };
		(agent as { name?: string }).name = undefined;
		expect(() => assertAppConfig({ ...shipped, agent })).toThrow(
			/agent is missing required key "name"/
		);
	});

	it("accepts the shipped fixture", () => {
		expect(() => assertAppConfig(shipped)).not.toThrow();
	});

	it("rejects a numeric limit that arrived as a string", () => {
		const fetch = { ...shipped.fetch, pageLimit: "1000" };
		expect(() => assertAppConfig({ ...shipped, fetch })).toThrow(
			/fetch\.pageLimit must be a positive integer/
		);
	});

	it("rejects a cache time that arrived as a string", () => {
		const cache = { ...shipped.cache, shortMs: "10000" };
		expect(() => assertAppConfig({ ...shipped, cache })).toThrow(
			/cache\.shortMs must be a non-negative number/
		);
	});

	it("rejects a message cap that is not positive", () => {
		const api = { ...shipped.api, maxMessagesPerTurn: 0 };
		expect(() => assertAppConfig({ ...shipped, api })).toThrow(
			/api\.maxMessagesPerTurn must be a positive integer/
		);
	});
});
