import { describe, expect, it } from "vitest";

import { extractInstanceProperties } from "./cdf-helpers";

describe("extractInstanceProperties", () => {
	const viewId = {
		space: "sp",
		externalId: "MyView",
		version: "v1",
		type: "view" as const,
	};

	it("reads nested properties (space -> viewKey)", () => {
		const node = { properties: { sp: { "MyView/v1": { name: "Pump" } } } };
		expect(extractInstanceProperties(node, viewId)).toEqual({ name: "Pump" });
	});

	it("reads flat properties (viewKey only)", () => {
		const node = { properties: { "MyView/v1": { name: "Pump" } } };
		expect(extractInstanceProperties(node, viewId)).toEqual({ name: "Pump" });
	});

	it("returns an empty object when properties are absent or do not match the view", () => {
		expect(extractInstanceProperties({}, viewId)).toEqual({});
		expect(extractInstanceProperties({ properties: "nope" }, viewId)).toEqual(
			{}
		);
		expect(
			extractInstanceProperties(
				{ properties: { sp: { "Other/v1": { a: 1 } } } },
				viewId
			)
		).toEqual({});
	});
});
