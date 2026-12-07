import { describe, expect, it } from "vitest";

import {
	NAVIGATE_CAUSE_MAP_CLIENT_TOOL,
	RCA_CLIENT_TOOLS,
} from "@/services/agent/clientTools";

describe("clientTools", () => {
	it("exposes NAVIGATE_CAUSE_MAP_CLIENT_TOOL in RCA_CLIENT_TOOLS", () => {
		expect(RCA_CLIENT_TOOLS).toEqual([NAVIGATE_CAUSE_MAP_CLIENT_TOOL]);
	});

	it("defines the navigate_cause_map client tool metadata", () => {
		expect(NAVIGATE_CAUSE_MAP_CLIENT_TOOL.type).toBe("clientTool");
		expect(NAVIGATE_CAUSE_MAP_CLIENT_TOOL.clientTool.name).toBe(
			"navigate_cause_map"
		);
		expect(
			NAVIGATE_CAUSE_MAP_CLIENT_TOOL.clientTool.description.length
		).toBeGreaterThan(0);
	});

	it("declares required top-level parameters for navigate_cause_map", () => {
		const { parameters } = NAVIGATE_CAUSE_MAP_CLIENT_TOOL.clientTool;

		expect(parameters.type).toBe("object");
		expect(parameters.required).toEqual([
			"level_name",
			"parent_path",
			"evaluations",
			"selected_key",
		]);
		expect(parameters.properties.level_name.type).toBe("string");
		expect(parameters.properties.parent_path.type).toBe("array");
		expect(parameters.properties.parent_path.items.type).toBe("string");
		expect(parameters.properties.selected_key.type).toBe("string");
	});

	it("declares the evaluations item schema with required fields", () => {
		const { evaluations } =
			NAVIGATE_CAUSE_MAP_CLIENT_TOOL.clientTool.parameters.properties;

		expect(evaluations.type).toBe("array");
		expect(evaluations.items.type).toBe("object");
		expect(evaluations.items.required).toEqual([
			"key",
			"label",
			"relevant",
			"reason",
		]);
		expect(evaluations.items.properties).toEqual({
			key: { type: "string" },
			label: { type: "string" },
			relevant: { type: "boolean" },
			reason: { type: "string" },
		});
	});
});
