import { describe, expect, it } from "vitest";
import {
	constructAgentMessageText,
	extractClassificationResult,
	filterFailureModesByAssetClass,
	findFailureModeByIdFromConfig,
	getFailureModeById,
	getNestedValue,
} from "../lib/classifier";
import type { ConfigData, FailureMode } from "../types";
import { DEFAULT_CONFIG } from "../types";

const FM_PUMP: FailureMode = {
	name: "Bearing Failure",
	description: "Bearing has failed",
	externalId: "bearing_failure",
	relevant_asset_classes: ["Pump", "Motor"],
};
const FM_GENERIC: FailureMode = {
	name: "General Fault",
	description: "Generic fault",
	externalId: "general_fault",
	relevant_asset_classes: [],
};
const FM_VALVE: FailureMode = {
	name: "Valve Leak",
	description: "Valve is leaking",
	externalId: "valve_leak",
	relevant_asset_classes: ["Valve"],
};

describe("getNestedValue", () => {
	it("returns null for null/undefined inputs", () => {
		expect(getNestedValue(null, "a")).toBeNull();
		expect(getNestedValue(undefined, "a")).toBeNull();
		expect(getNestedValue({ a: 1 }, null)).toBeNull();
	});

	it("returns top-level value", () => {
		expect(getNestedValue({ name: "foo" }, "name")).toBe("foo");
	});

	it("returns nested value via comma-separated path", () => {
		expect(getNestedValue({ a: { b: { c: 42 } } }, "a,b,c")).toBe(42);
	});

	it("returns nested value via dot-separated path", () => {
		expect(getNestedValue({ a: { b: 99 } }, "a.b")).toBe(99);
	});

	it("returns null if path does not exist", () => {
		expect(getNestedValue({ a: 1 }, "b")).toBeNull();
		expect(getNestedValue({ a: { b: 1 } }, "a,c")).toBeNull();
	});
});

describe("filterFailureModesByAssetClass", () => {
	const modes = [FM_PUMP, FM_GENERIC, FM_VALVE];

	it("returns all modes for Unknown asset class", () => {
		expect(filterFailureModesByAssetClass(modes, "Unknown")).toHaveLength(3);
	});

	it("returns all modes for empty/null asset class", () => {
		expect(filterFailureModesByAssetClass(modes, null)).toHaveLength(3);
		expect(filterFailureModesByAssetClass(modes, "")).toHaveLength(3);
	});

	it("returns matching + generic modes for a specific class", () => {
		const result = filterFailureModesByAssetClass(modes, "Pump");
		expect(result).toContainEqual(FM_PUMP);
		expect(result).toContainEqual(FM_GENERIC);
		expect(result).not.toContainEqual(FM_VALVE);
	});

	it("is case-insensitive", () => {
		const result = filterFailureModesByAssetClass(modes, "pump");
		expect(result).toContainEqual(FM_PUMP);
	});

	it("returns all for 'unspecified' and 'error'", () => {
		expect(filterFailureModesByAssetClass(modes, "unspecified")).toHaveLength(
			3
		);
		expect(filterFailureModesByAssetClass(modes, "error")).toHaveLength(3);
	});
});

describe("constructAgentMessageText", () => {
	it("includes work order text and failure modes", () => {
		const text = constructAgentMessageText("Pump broken", [FM_PUMP]);
		expect(text).toContain("Pump broken");
		expect(text).toContain("Bearing Failure");
		expect(text).toContain("bearing_failure");
	});

	it("handles empty failure modes", () => {
		const text = constructAgentMessageText("WO text", []);
		expect(text).toContain("WO text");
		expect(text).toContain("Available Failure Modes:");
	});
});

describe("extractClassificationResult", () => {
	const findById = (id: string) => {
		const map: Record<string, FailureMode> = { bearing_failure: FM_PUMP };
		return map[id] ?? null;
	};

	it("extracts a valid classification", () => {
		const result = extractClassificationResult(
			{
				text: '{"failure_mode_external_id": "bearing_failure", "reasoning": "Bearing worn"}',
			},
			findById
		);
		expect(result.failure_mode_external_id).toBe("bearing_failure");
		expect(result.failure_mode_name).toBe("Bearing Failure");
		expect(result.reasoning).toBe("Bearing worn");
	});

	it("handles extra text around JSON", () => {
		const result = extractClassificationResult(
			{
				text: 'Here is my result: {"failure_mode_external_id": "bearing_failure", "reasoning": "ok"} done.',
			},
			findById
		);
		expect(result.failure_mode_external_id).toBe("bearing_failure");
	});

	it("returns error for unknown failure mode id", () => {
		const result = extractClassificationResult(
			{ text: '{"failure_mode_external_id": "unknown_id"}' },
			findById
		);
		expect(result.error).toBeDefined();
	});

	it("returns error for missing failure_mode_external_id", () => {
		const result = extractClassificationResult(
			{ text: '{"reasoning": "not sure"}' },
			findById
		);
		expect(result.error).toContain("Not classifiable");
		expect(result.error).toContain("not sure");
	});

	it("returns error for invalid JSON", () => {
		const result = extractClassificationResult(
			{ text: "not json at all" },
			findById
		);
		expect(result.error).toBeDefined();
	});

	it("returns error when text is empty", () => {
		const result = extractClassificationResult({ text: "" }, findById);
		expect(result.error).toBeDefined();
	});

	it("handles error response", () => {
		const result = extractClassificationResult(
			{ error: "Agent failed" },
			findById
		);
		expect(result.error).toBeDefined();
	});
});

describe("getFailureModeById", () => {
	it("finds mode by externalId", () => {
		expect(getFailureModeById([FM_PUMP, FM_GENERIC], "bearing_failure")).toBe(
			FM_PUMP
		);
	});

	it("returns null if not found", () => {
		expect(getFailureModeById([FM_PUMP], "missing")).toBeNull();
	});

	it("returns null for empty array", () => {
		expect(getFailureModeById([], "bearing_failure")).toBeNull();
	});
});

describe("findFailureModeByIdFromConfig", () => {
	const config: ConfigData = {
		...DEFAULT_CONFIG,
		failure_modes: [FM_PUMP, FM_GENERIC],
	};

	it("finds by externalId from config", () => {
		expect(findFailureModeByIdFromConfig(config, "bearing_failure")).toBe(
			FM_PUMP
		);
	});

	it("returns null for missing id", () => {
		expect(findFailureModeByIdFromConfig(config, "nope")).toBeNull();
	});
});
