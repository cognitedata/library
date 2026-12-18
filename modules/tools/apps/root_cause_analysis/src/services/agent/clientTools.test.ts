import { describe, expect, it } from "vitest";

import { createMockAppConfigWithPrompts } from "@/__mocks__/app-config";
import {
	getNavigateCauseMapClientTool,
	getRcaClientTools,
} from "@/services/agent/clientTools";

describe("clientTools", () => {
	it("exposes getNavigateCauseMapClientTool() in getRcaClientTools()", () => {
		expect(getRcaClientTools()).toEqual([getNavigateCauseMapClientTool()]);
	});

	it("reads the navigate_cause_map description from config", () => {
		const config = createMockAppConfigWithPrompts({
			navigateCauseMapToolDescription: "Custom cause map tool description.",
		});
		const tool = getNavigateCauseMapClientTool(config);

		expect(tool.type).toBe("clientTool");
		expect(tool.clientTool.name).toBe("navigate_cause_map");
		expect(tool.clientTool.description).toBe(
			"Custom cause map tool description."
		);
	});

	it("declares required top-level parameters for navigate_cause_map", () => {
		const { parameters } = getNavigateCauseMapClientTool().clientTool;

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
			getNavigateCauseMapClientTool().clientTool.parameters.properties;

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
