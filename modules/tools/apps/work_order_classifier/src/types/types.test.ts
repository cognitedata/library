import { describe, expect, it } from "vitest";
import { configFromDict, configToDict, DEFAULT_CONFIG } from "../types";

describe("configFromDict", () => {
	it("parses a full config dict", () => {
		const raw = {
			model_space: "my_space",
			model_external_id: "WorkOrder",
			model_version: "v1",
			work_order_instance_space: "instances",
			work_order_view_external_id: "WO",
			work_order_text_fields: ["name", "description"],
			path_to_asset_class_work_orders: "assetClass",
			work_order_classification_field: "classification",
			work_order_lookup_fields: ["name"],
			header_color: "#123456",
			logo_url: "https://logo.com/img.png",
			header_text_color: "black",
			asset_class_external_id: "AssetClass",
			work_orders_query: null,
			work_orders_filter: null,
			last_updated: "2026-01-01",
			asset_classes: [
				{ name: "Pump", description: "Pump equip", externalId: "pump" },
			],
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "Bearing",
					relevant_asset_classes: ["Pump"],
					externalId: "bearing",
				},
			],
		};
		const config = configFromDict(raw);
		expect(config.model_space).toBe("my_space");
		expect(config.model_external_id).toBe("WorkOrder");
		expect(config.work_order_text_fields).toEqual(["name", "description"]);
		expect(config.asset_classes).toHaveLength(1);
		expect(config.asset_classes[0].name).toBe("Pump");
		expect(config.failure_modes).toHaveLength(1);
		expect(config.failure_modes[0].externalId).toBe("bearing");
		expect(config.last_updated).toBe("2026-01-01");
	});

	it("ignores selected_agent from older config files and no longer writes it", () => {
		const config = configFromDict({ selected_agent: "legacy-agent" });
		expect(config).not.toHaveProperty("selected_agent");
		expect(configToDict(config)).not.toHaveProperty("selected_agent");
	});

	it("applies defaults for missing optional fields", () => {
		const config = configFromDict({});
		expect(config.model_space).toBeNull();
		expect(config.asset_classes).toEqual([]);
		expect(config.failure_modes).toEqual([]);
		expect(config.work_order_view_external_id).toBe("CogniteActivity");
		expect(config.work_order_text_fields).toEqual([]);
	});

	it("does not throw on non-array asset_classes or null failure modes", () => {
		const config = configFromDict({
			asset_classes: "bad",
			failure_modes: [null],
		});
		expect(config.asset_classes).toEqual([]);
		expect(config.failure_modes).toEqual([]);
	});

	it("drops non-record entries but keeps valid ones", () => {
		const config = configFromDict({
			asset_classes: [null, "x", [], { name: "Pump" }],
			failure_modes: [1, { name: "Leak" }],
		});
		expect(config.asset_classes.map((a) => a.name)).toEqual(["Pump"]);
		expect(config.failure_modes.map((f) => f.name)).toEqual(["Leak"]);
	});

	it("tolerates legacy keys on import but never writes them", () => {
		const config = configFromDict({
			model_external_id: "Legacy",
			work_orders_query: "{items{}}",
			work_orders_filter: "assets: {}",
		});
		expect(config.model_external_id).toBe("Legacy");
		const dict = configToDict(config);
		expect(dict).not.toHaveProperty("model_external_id");
		expect(dict).not.toHaveProperty("work_orders_query");
		expect(dict).not.toHaveProperty("work_orders_filter");
	});

	it("parses path_to_asset_class_related_views", () => {
		const raw = {
			path_to_asset_class_related_views: [
				{ space: "s1", externalId: "v1", version: "1" },
				{ space: "s2", externalId: "v2", version: "2" },
				{ invalid: true }, // should be skipped
			],
		};
		const config = configFromDict(raw);
		expect(config.path_to_asset_class_related_views).toHaveLength(2);
		expect(config.path_to_asset_class_related_views?.[0].space).toBe("s1");
	});

	it("returns undefined for empty related_views array", () => {
		const config = configFromDict({ path_to_asset_class_related_views: [] });
		expect(config.path_to_asset_class_related_views).toBeUndefined();
	});

	it("returns undefined for non-array related_views", () => {
		const config = configFromDict({
			path_to_asset_class_related_views: "not-array",
		});
		expect(config.path_to_asset_class_related_views).toBeUndefined();
	});

	it("maps failure modes using relevantAssetClasses camelCase key", () => {
		const raw = {
			failure_modes: [
				{
					name: "Bearing",
					description: "Bearing failure",
					relevantAssetClasses: ["Pump", "Motor"],
					external_id: "bearing",
				},
			],
		};
		const config = configFromDict(raw);
		expect(config.failure_modes[0].relevant_asset_classes).toEqual([
			"Pump",
			"Motor",
		]);
		expect(config.failure_modes[0].externalId).toBe("bearing");
	});
});

describe("configToDict / configFromDict round-trip", () => {
	it("round-trips DEFAULT_CONFIG without loss", () => {
		const dict = configToDict(DEFAULT_CONFIG);
		const restored = configFromDict(dict as Record<string, unknown>);
		expect(restored.asset_classes).toEqual(DEFAULT_CONFIG.asset_classes);
		expect(restored.failure_modes).toEqual(DEFAULT_CONFIG.failure_modes);
		expect(restored.model_space).toBe(DEFAULT_CONFIG.model_space);
		expect(restored.header_color).toBe(DEFAULT_CONFIG.header_color);
	});

	it("round-trips a full config without loss", () => {
		const original = {
			...DEFAULT_CONFIG,
			model_space: "space1",
			failure_modes: [
				{
					name: "Corrosion",
					description: "desc",
					relevant_asset_classes: ["Pipe"],
					externalId: "corrosion",
				},
			],
			asset_classes: [
				{ name: "Pipe", description: "pipe", externalId: "pipe" },
			],
		};
		const dict = configToDict(original);
		const restored = configFromDict(dict as Record<string, unknown>);
		expect(restored.model_space).toBe("space1");
		expect(restored.failure_modes[0].externalId).toBe("corrosion");
		expect(restored.asset_classes[0].externalId).toBe("pipe");
	});
});
