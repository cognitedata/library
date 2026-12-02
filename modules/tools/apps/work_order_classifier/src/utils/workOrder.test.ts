import { describe, expect, it } from "vitest";
import type { WorkOrder } from "../types";
import {
	getAssetClassForClassification,
	getWorkOrderText,
} from "../utils/workOrder";

const makeWO = (overrides: Partial<WorkOrder> = {}): WorkOrder => ({
	text: "",
	asset_class: "Unknown",
	...overrides,
});

describe("getWorkOrderText", () => {
	it("returns text without prepending name when both present", () => {
		expect(
			getWorkOrderText(makeWO({ name: "WO-001", text: "Pump noise" }))
		).toBe("Pump noise");
	});

	it("does not duplicate name already contained in text", () => {
		expect(
			getWorkOrderText(
				makeWO({ name: "Pump leak", text: "Pump leak\nSeal dripping" })
			)
		).toBe("Pump leak\nSeal dripping");
	});

	it("returns name as fallback when text is empty", () => {
		expect(getWorkOrderText(makeWO({ name: "WO-001", text: "" }))).toBe(
			"WO-001"
		);
	});

	it("returns text only when name is missing", () => {
		expect(
			getWorkOrderText(makeWO({ name: undefined, text: "Pump noise" }))
		).toBe("Pump noise");
	});

	it("returns empty string when both empty", () => {
		expect(getWorkOrderText(makeWO({ name: "", text: "" }))).toBe("");
	});
});

describe("getAssetClassForClassification", () => {
	it("returns the asset class when specified", () => {
		expect(
			getAssetClassForClassification(makeWO({ asset_class: "Pump" }))
		).toBe("Pump");
	});

	it("returns Unknown when asset class is Unknown", () => {
		expect(
			getAssetClassForClassification(makeWO({ asset_class: "Unknown" }))
		).toBe("Unknown");
	});

	it("returns Unknown when asset class is empty string", () => {
		expect(getAssetClassForClassification(makeWO({ asset_class: "" }))).toBe(
			"Unknown"
		);
	});

	it("returns Unknown when asset class is undefined", () => {
		expect(
			getAssetClassForClassification(makeWO({ asset_class: undefined }))
		).toBe("Unknown");
	});
});
