import { beforeEach, describe, expect, it } from "vitest";

import {
	executeRcaClientTool,
	handleNavigateCauseMap,
} from "@/services/agent/navigateCauseMap";
import { getCauseMapSnapshot, resetCauseMap } from "@/stores/causeMapStore";

beforeEach(() => {
	resetCauseMap();
});

const evaluation = (key: string) => [
	{ key, label: key, relevant: true, reason: "because" },
];

describe("handleNavigateCauseMap next-level guidance", () => {
	it("falls back to a default level name", () => {
		handleNavigateCauseMap({
			selected_key: "cause_map_PU",
			evaluations: evaluation("cause_map_PU"),
		});

		expect(getCauseMapSnapshot().levels[0]?.name).toBe("Unknown Level");
	});

	it("lists failure modes with their labels and failure rates after an equipment class", () => {
		const result = handleNavigateCauseMap({
			level_name: "Equipment Class",
			selected_key: "cause_map_PU",
			evaluations: evaluation("cause_map_PU"),
		});

		expect(result.text).toContain("Available items at the next level:");
		expect(result.text).toContain(
			"- AIR: Abnormal Instrument Reading (Failure Rate: 9.13)"
		);
		expect(result.text).toContain('parent_path: ["cause_map_PU"]');
	});

	it("lists root cause categories at the leaf level", () => {
		const result = handleNavigateCauseMap({
			level_name: "Failure Mechanism",
			parent_path: ["cause_map_PU", "AIR"],
			selected_key: "General",
			evaluations: evaluation("General"),
		});

		expect(result.text).toContain("Root cause categories:");
		expect(result.text).toContain(
			"- Design-related causes: Improper capacity, Improper material"
		);
	});

	it("says the end of the path was reached when the selection has no children", () => {
		const result = handleNavigateCauseMap({
			level_name: "Equipment Class",
			selected_key: "not_in_the_map",
			evaluations: evaluation("not_in_the_map"),
		});

		expect(result).toEqual({
			ok: true,
			text: expect.stringContaining("No further sub-sections found"),
		});
	});

	it("still records the level when the parent path is unknown", () => {
		const result = handleNavigateCauseMap({
			level_name: "Failure Mode",
			parent_path: ["no", "such", "path"],
			selected_key: "AIR",
			evaluations: evaluation("AIR"),
		});

		expect(result.ok).toBe(true);
		expect(
			getCauseMapSnapshot().levels[0]?.evaluations[0]?.failureRate
		).toBeUndefined();
	});

	it("keeps a failure rate the agent already supplied", () => {
		handleNavigateCauseMap({
			level_name: "Failure Mode",
			parent_path: ["cause_map_PU"],
			selected_key: "AIR",
			evaluations: [
				{
					key: "AIR",
					label: "AIR",
					relevant: true,
					reason: "r",
					failureRate: 1.5,
				},
			],
		});

		expect(getCauseMapSnapshot().levels[0]?.evaluations[0]?.failureRate).toBe(
			1.5
		);
	});
});

describe(executeRcaClientTool.name, () => {
	const args = {
		level_name: "Equipment Class",
		selected_key: "cause_map_PU",
		evaluations: evaluation("cause_map_PU"),
	};

	it("runs navigate_cause_map with JSON string arguments", () => {
		const result = executeRcaClientTool({
			clientTool: {
				name: "navigate_cause_map",
				arguments: JSON.stringify(args),
			},
		});

		expect(result.ok).toBe(true);
		expect(getCauseMapSnapshot().levels).toHaveLength(1);
	});

	it("runs navigate_cause_map with object arguments", () => {
		expect(
			executeRcaClientTool({
				clientTool: { name: "navigate_cause_map", arguments: args },
			}).ok
		).toBe(true);
	});

	it("treats missing or unparseable arguments as empty and reports the validation error", () => {
		expect(
			executeRcaClientTool({ clientTool: { name: "navigate_cause_map" } }).ok
		).toBe(false);
		expect(
			executeRcaClientTool({
				clientTool: { name: "navigate_cause_map", arguments: "{oops" },
			}).ok
		).toBe(false);
	});

	it("rejects unsupported tools", () => {
		expect(executeRcaClientTool({ clientTool: { name: "other" } }).text).toBe(
			"Unsupported client tool: other"
		);
		expect(executeRcaClientTool({}).text).toBe(
			"Unsupported client tool: unknown"
		);
	});
});
