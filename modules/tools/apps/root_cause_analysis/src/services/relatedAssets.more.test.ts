import { describe, expect, it } from "vitest";

import {
	entityTypeFromViewExternalId,
	getRelatedAssetInstanceType,
	hydrateRelatedAssetRefs,
	inferEntityTypeFromExternalId,
	normalizeEntityType,
	parseRelatedAssetsFromAgentPayload,
	resolveRelatedEntityType,
	toAgentAssetsAndEquipmentRef,
	toAgentAssetType,
	toEvidenceRelatedAssetRef,
	toFallbackEnrichedRelatedAsset,
} from "./relatedAssets";

describe("agent asset types", () => {
	it("maps entity types to the agent vocabulary", () => {
		expect(toAgentAssetType("floc")).toBe("functionalLocation");
		expect(toAgentAssetType("equipmentTag")).toBe("equipmentTag");
	});

	it("includes the name and description only when present", () => {
		const bare = toAgentAssetsAndEquipmentRef({
			space: "sp",
			externalId: "a",
			entityType: "asset",
			properties: {},
		});
		const full = toAgentAssetsAndEquipmentRef({
			space: "sp",
			externalId: "a",
			name: "Pump",
			description: "Feed pump",
			entityType: "equipment",
			properties: {},
		});

		expect(bare).toEqual({ space: "sp", externalId: "a", type: "asset" });
		expect(full).toEqual({
			space: "sp",
			externalId: "a",
			type: "equipment",
			name: "Pump",
			description: "Feed pump",
		});
	});
});

describe(normalizeEntityType.name, () => {
	it("ignores non-strings and blanks and normalises separators and case", () => {
		expect(normalizeEntityType(undefined)).toBeUndefined();
		expect(normalizeEntityType("   ")).toBeUndefined();
		expect(normalizeEntityType("Functional Location")).toBe("floc");
		expect(normalizeEntityType("equipment_tag")).toBe("equipmentTag");
		expect(normalizeEntityType("EQUIPMENT")).toBe("equipment");
		expect(normalizeEntityType("pump")).toBeUndefined();
	});
});

describe(inferEntityTypeFromExternalId.name, () => {
	it.each([
		["EQTAG-1", "equipmentTag"],
		["eqt-2", "equipment"],
		["CXR-9", "floc"],
		["FLOC-3", "floc"],
		["unit-FLOC-7", "floc"],
		["pump-1", undefined],
	])("infers %s as %s", (externalId, expected) => {
		expect(inferEntityTypeFromExternalId(externalId)).toBe(expected);
	});

	it("lets an explicit type win over the external id", () => {
		expect(resolveRelatedEntityType("equipment", "FLOC-1")).toBe("equipment");
		expect(resolveRelatedEntityType(undefined, "FLOC-1")).toBe("floc");
		expect(resolveRelatedEntityType(undefined, "pump")).toBeUndefined();
	});
});

describe(entityTypeFromViewExternalId.name, () => {
	it("maps view ids and returns undefined for unknown or missing ones", () => {
		expect(entityTypeFromViewExternalId(undefined)).toBeUndefined();
		expect(entityTypeFromViewExternalId("Functional_Location")).toBe("floc");
		expect(entityTypeFromViewExternalId("Equipment")).toBe("equipment");
		expect(entityTypeFromViewExternalId("CogniteAsset")).toBeUndefined();
	});
});

describe("evidence references", () => {
	it("resolves the instance type for every entity type", () => {
		expect(getRelatedAssetInstanceType("equipment")).toBe("equipment");
		expect(getRelatedAssetInstanceType("floc")).toBe("asset");
		expect(getRelatedAssetInstanceType("equipmentTag")).toBe("asset");
		expect(getRelatedAssetInstanceType("asset")).toBe("asset");
	});

	it("builds evidence refs from a typed, an inferred and an untyped reference", () => {
		expect(
			toEvidenceRelatedAssetRef({
				space: "sp",
				externalId: "x",
				entityType: "equipment",
				name: "Motor",
				description: "d",
			})
		).toEqual({
			space: "sp",
			externalId: "x",
			name: "Motor",
			description: "d",
			type: "equipment",
		});
		expect(
			toEvidenceRelatedAssetRef({ space: "sp", externalId: "EQT-1" })
		).toEqual({
			space: "sp",
			externalId: "EQT-1",
			type: "equipment",
		});
		expect(
			toEvidenceRelatedAssetRef({ space: "sp", externalId: "plain" })
		).toEqual({
			space: "sp",
			externalId: "plain",
			type: "asset",
		});
	});

	it("builds a fallback enriched asset named after its external id", () => {
		expect(
			toFallbackEnrichedRelatedAsset({ space: "sp", externalId: "FLOC-1" })
		).toEqual({
			space: "sp",
			externalId: "FLOC-1",
			name: "FLOC-1",
			description: undefined,
			entityType: "floc",
			properties: {},
		});
		expect(
			toFallbackEnrichedRelatedAsset({
				space: "sp",
				externalId: "p",
				name: "Pump",
				entityType: "equipment",
			}).name
		).toBe("Pump");
	});
});

describe(parseRelatedAssetsFromAgentPayload.name, () => {
	it("parses a flat list, skipping invalid entries and duplicates", () => {
		const refs = parseRelatedAssetsFromAgentPayload({
			related_entities: [
				{
					space: "sp",
					externalId: "a",
					name: "A",
					description: "first",
					type: "equipment",
				},
				{ space: "sp", external_id: "b" },
				{ name: " Named only " },
				{ space: "sp", externalId: "a" },
				null,
				"text",
				{ space: "sp" },
			],
		});

		expect(refs).toEqual([
			{
				space: "sp",
				externalId: "a",
				name: "A",
				description: "first",
				entityType: "equipment",
			},
			{ space: "sp", externalId: "b" },
			{ space: "", externalId: "Named only", name: " Named only " },
		]);
	});

	it("reads nested lists by entity type, with the related_assets alias", () => {
		const refs = parseRelatedAssetsFromAgentPayload({
			related_assets: {
				equipment: [{ space: "sp", externalId: "motor" }],
				functionalLocations: [{ space: "sp", externalId: "unit-a" }],
				equipment_tags: [{ space: "sp", externalId: "tag-a" }],
				expanded_entities: [
					{ space: "sp", externalId: "other", type: "asset" },
				],
				ignored: "not a list",
			},
		});

		expect(refs.map((ref) => [ref.externalId, ref.entityType])).toEqual([
			["motor", "equipment"],
			["unit-a", "floc"],
			["tag-a", "equipmentTag"],
			["other", "asset"],
		]);
	});

	it("adds top-level expanded entities, functional locations and the primary floc once", () => {
		const refs = parseRelatedAssetsFromAgentPayload({
			related_entities: "not a list or object",
			expanded_entities: [{ space: "sp", externalId: "e1" }],
			functional_locations: [{ space: "sp", externalId: "f1" }],
			primary_floc: { space: "sp", externalId: "f1" },
		});

		expect(refs.map((ref) => [ref.externalId, ref.entityType])).toEqual([
			["e1", undefined],
			["f1", "floc"],
		]);
	});

	it("defaults a primary floc without a type to floc and ignores non-objects", () => {
		expect(
			parseRelatedAssetsFromAgentPayload({
				primary_floc: { space: "sp", externalId: "pf" },
			})
		).toEqual([{ space: "sp", externalId: "pf", entityType: "floc" }]);
		expect(parseRelatedAssetsFromAgentPayload({ primary_floc: "pf" })).toEqual(
			[]
		);
		expect(parseRelatedAssetsFromAgentPayload({ primary_floc: {} })).toEqual(
			[]
		);
		expect(parseRelatedAssetsFromAgentPayload({})).toEqual([]);
	});
});

describe(hydrateRelatedAssetRefs.name, () => {
	it("fills a missing space from the primary asset and leaves everything else alone", () => {
		const assets = [
			{ space: "", externalId: "a" },
			{ space: "other", externalId: "b" },
		];

		expect(
			hydrateRelatedAssetRefs(assets, { space: " main ", externalId: "p" })
		).toEqual([
			{ space: "main", externalId: "a" },
			{ space: "other", externalId: "b" },
		]);
		expect(
			hydrateRelatedAssetRefs(assets, { space: "  ", externalId: "p" })
		).toBe(assets);
	});
});
