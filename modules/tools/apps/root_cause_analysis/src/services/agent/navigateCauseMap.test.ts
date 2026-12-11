import { createHash } from "node:crypto";
import { beforeEach, describe, expect, it } from "vitest";

import {
	executeRcaClientTool,
	expandCauseMaps,
	handleNavigateCauseMap,
} from "@/services/agent/navigateCauseMap";
import { getCauseMapSnapshot, resetCauseMap } from "@/stores/causeMapStore";

beforeEach(() => {
	resetCauseMap();
});

const evaluation = (key: string) => [
	{ key, label: key, relevant: true, reason: "because" },
];

describe("handleNavigateCauseMap", () => {
	it("rejects calls without evaluations or selected_key", () => {
		const result = handleNavigateCauseMap({
			level_name: "Equipment Class",
			parent_path: [],
			evaluations: [],
			selected_key: "",
		});

		expect(result.ok).toBe(false);
		expect(result.text).toContain("evaluations");
	});

	it("pushes a level and returns next-level guidance for pumps", () => {
		const result = handleNavigateCauseMap({
			level_name: "Equipment Class",
			parent_path: [],
			selected_key: "cause_map_PU",
			evaluations: [
				{
					key: "cause_map_PU",
					label: "Pumps",
					relevant: true,
					reason: "Asset is a centrifugal pump",
				},
				{
					key: "cause_map_HE",
					label: "Heat Exchangers",
					relevant: false,
					reason: "Not a heat exchanger",
				},
			],
		});

		expect(result.ok).toBe(true);
		expect(result.text).toContain("cause_map_PU");
		expect(result.text).toContain("Available items at the next level:");
		expect(result.text).toContain(
			"- AIR: Abnormal Instrument Reading (Failure Rate: 9.13)"
		);
		expect(result.text).toContain('parent_path: ["cause_map_PU"]');
		expect(getCauseMapSnapshot().levels).toHaveLength(1);
		expect(getCauseMapSnapshot().levels[0]?.selectedKey).toBe("cause_map_PU");
	});

	it("enriches evaluations with failure rates from the selected parent node", () => {
		handleNavigateCauseMap({
			level_name: "Failure Mode",
			parent_path: ["cause_map_PU"],
			selected_key: "AIR",
			evaluations: [
				{
					key: "AIR",
					label: "Abnormal Instrument Reading",
					relevant: true,
					reason: "The symptom is consistent with an abnormal reading.",
				},
			],
		});

		expect(getCauseMapSnapshot().levels[0]?.evaluations[0]?.failureRate).toBe(
			9.13
		);
	});

	it("returns ok:false without throwing when evaluations is a string", () => {
		const call = () =>
			handleNavigateCauseMap({
				level_name: "x",
				parent_path: "cause_map_PU",
				evaluations: "abc",
				selected_key: "k",
			});

		expect(call).not.toThrow();
		expect(call().ok).toBe(false);
		expect(getCauseMapSnapshot().levels).toHaveLength(0);
	});

	it("returns ok:false without throwing when evaluations contains null", () => {
		const call = () =>
			handleNavigateCauseMap({
				level_name: "x",
				evaluations: [null],
				selected_key: "k",
			});

		expect(call).not.toThrow();
		expect(call().ok).toBe(false);
		expect(getCauseMapSnapshot().levels).toHaveLength(0);
	});

	it("rejects string parent_path and does not push a level", () => {
		const result = handleNavigateCauseMap({
			level_name: "x",
			parent_path: "cause_map_PU",
			evaluations: [
				{ key: "cause_map_PU", label: "PU", relevant: true, reason: "r" },
			],
			selected_key: "AIR",
		});

		expect(result.ok).toBe(false);
		expect(getCauseMapSnapshot().levels).toHaveLength(0);
	});
});

describe("expandCauseMaps", () => {
	it("matches the SHA-256 hash of the original merged cause maps", () => {
		const expanded = expandCauseMaps();
		const hash = createHash("sha256")
			.update(JSON.stringify(expanded))
			.digest("hex");

		expect(hash).toBe(
			"3509b530af0528f08c067128e021a8c58b1015b9f1edba6056d37d71ecbd61b8"
		);
	});

	it("expands the failure mechanism without a Failure Rate key without adding one", () => {
		const expanded = expandCauseMaps();
		const ve = expanded.cause_map_VE;
		expect(ve && typeof ve === "object" && !Array.isArray(ve)).toBe(true);
		const oth =
			ve && typeof ve === "object" && !Array.isArray(ve) ? ve.OTH : undefined;
		expect(oth && typeof oth === "object" && !Array.isArray(oth)).toBe(true);
		const leaf =
			oth && typeof oth === "object" && !Array.isArray(oth)
				? oth["Leakage-Mechanical Failure"]
				: undefined;

		expect(leaf && typeof leaf === "object" && !Array.isArray(leaf)).toBe(true);
		expect("Failure Rate" in (leaf as Record<string, unknown>)).toBe(false);
	});
});

describe("handleNavigateCauseMap next-level guidance", () => {
	it("falls back to a default level name", () => {
		handleNavigateCauseMap({
			selected_key: "cause_map_PU",
			evaluations: evaluation("cause_map_PU"),
		});

		expect(getCauseMapSnapshot().levels[0]?.name).toBe("Unknown Level");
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
