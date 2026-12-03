import { describe, expect, it } from "vitest";
import { extractInstanceProps, type ViewReference } from "./index";

describe("extractInstanceProps", () => {
	const view: ViewReference = {
		space: "my_space",
		externalId: "MyView",
		version: "v1",
	};

	it("extracts properties from primary format: properties[space][externalId/version]", () => {
		const node = {
			externalId: "node-1",
			space: "instances",
			instanceType: "node" as const,
			properties: {
				my_space: {
					"MyView/v1": { name: "Test", status: "active" },
				},
			},
		};

		const result = extractInstanceProps<{ name: string; status: string }>(
			node,
			view
		);
		expect(result.externalId).toBe("node-1");
		expect(result.space).toBe("instances");
		expect(result.name).toBe("Test");
		expect(result.status).toBe("active");
	});

	it("returns externalId and space even when no properties match", () => {
		const node = {
			externalId: "node-5",
			space: "instances",
			instanceType: "node" as const,
			properties: {},
		};

		const result = extractInstanceProps(node, view);
		expect(result.externalId).toBe("node-5");
		expect(result.space).toBe("instances");
	});

	it("handles node with undefined properties", () => {
		const node = {
			externalId: "node-6",
			space: "instances",
			instanceType: "node" as const,
		};

		const result = extractInstanceProps(node, view);
		expect(result.externalId).toBe("node-6");
		expect(result.space).toBe("instances");
	});
});
