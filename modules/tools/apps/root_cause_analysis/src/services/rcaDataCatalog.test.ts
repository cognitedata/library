import { describe, expect, it } from "vitest";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { defined } from "@/test/defined";
import type { AssetSummary } from "@/types/asset";
import { instanceKey } from "@/utils/cdfDirectRef";
import {
	buildInvestigationRcaCatalog,
	collectFlocFiles,
	collectFlocTimeSeries,
	computePathDistanceFromPrimary,
	formatRcaDataCatalogForPrompt,
	formatTimeSeriesForSelectionPrompt,
	getAllFlocsInCatalog,
	partitionResourcesAcrossFlocs,
	partitionResourcesForFloc,
	type RcaDataCatalog,
	sortFlocsByPathDistance,
} from "./rcaDataCatalog";

describe(formatRcaDataCatalogForPrompt.name, () => {
	it("includes primary asset and section headers", () => {
		const catalog = minimalCatalog();
		const prompt = formatRcaDataCatalogForPrompt(catalog);

		expect(prompt).toContain("Primary asset: sp:plant");
		expect(prompt).toContain("=== AVAILABLE TIME SERIES");
		expect(prompt).not.toContain("linkedAssetRefs");
	});
});

describe(formatTimeSeriesForSelectionPrompt.name, () => {
	it("adds linked equipment from catalog assets", () => {
		const catalog = catalogWithEquipmentHierarchy();

		const entries = formatTimeSeriesForSelectionPrompt(
			catalog.timeSeries,
			catalog
		);

		expect(entries[0]?.linkedEquipment).toEqual([
			{ space: "sp", externalId: "eq-1", name: "Pump" },
		]);
	});
});

describe(computePathDistanceFromPrimary.name, () => {
	it("returns zero for the primary asset", () => {
		const catalog = catalogWithEquipmentHierarchy();
		expect(computePathDistanceFromPrimary(catalog, catalog.primaryAsset)).toBe(
			0
		);
	});

	it("uses path segments when available", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const child = defined(
			catalog.assetsAndEquipment.find((a) => a.externalId === "unit-1")
		);

		expect(computePathDistanceFromPrimary(catalog, child)).toBe(1);
	});
});

describe(sortFlocsByPathDistance.name, () => {
	it("orders flocs by distance from primary", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const flocs = getAllFlocsInCatalog(catalog);

		const sorted = sortFlocsByPathDistance(catalog, flocs);

		expect(sorted.map((f) => f.externalId)).toEqual(["plant", "unit-1"]);
	});
});

describe(partitionResourcesForFloc.name, () => {
	it("assigns time series linked to direct equipment to the floc row", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const floc = defined(
			catalog.assetsAndEquipment.find((a) => a.externalId === "unit-1")
		);
		const assignedKeys = new Set<string>();

		const partition = partitionResourcesForFloc(catalog, floc, assignedKeys);

		expect(partition.flocRow[0]?.externalId).toBe("ts-1");
		expect(
			assignedKeys.has(instanceKey({ space: "sp", externalId: "ts-1" }))
		).toBe(true);
	});
});

describe(partitionResourcesAcrossFlocs.name, () => {
	it("assigns each resource to a single floc partition", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const partitions = partitionResourcesAcrossFlocs(catalog);

		const unitKey = instanceKey({ space: "sp", externalId: "unit-1" });
		const plantKey = instanceKey({ space: "sp", externalId: "plant" });

		expect(partitions.get(unitKey)?.flocRow).toHaveLength(1);
		expect(partitions.get(plantKey)?.flocRow).toHaveLength(0);
	});
});

describe(collectFlocTimeSeries.name, () => {
	it("returns only time series refs from a partition", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const partition = partitionResourcesForFloc(
			catalog,
			defined(
				catalog.assetsAndEquipment.find((a) => a.externalId === "unit-1")
			),
			new Set()
		);

		const refs = collectFlocTimeSeries(partition, catalog);

		expect(refs.map((r) => r.externalId)).toEqual(["ts-1"]);
	});
});

describe(collectFlocFiles.name, () => {
	it("returns only file refs from a partition", () => {
		const catalog = minimalCatalog({
			files: [
				{
					space: "sp",
					externalId: "doc-1",
					linkedAssetRefs: [{ space: "sp", externalId: "plant" }],
				},
			],
		});
		const partition = partitionResourcesForFloc(
			catalog,
			catalog.primaryAsset,
			new Set()
		);

		const refs = collectFlocFiles(partition, catalog);

		expect(refs.map((r) => r.externalId)).toEqual(["doc-1"]);
	});
});

describe(buildInvestigationRcaCatalog.name, () => {
	it("builds catalog refs from parsed evidence", () => {
		const selected: AssetSummary = {
			space: "sp",
			externalId: "plant",
			name: "Plant",
			description: "",
		};
		const evidence: ParsedEvidence = {
			assets: [
				{
					space: "sp",
					externalId: "eq-1",
					type: "equipment",
					name: "Pump",
				},
			],
			timeSeries: [{ space: "sp", externalId: "ts-1", name: "Flow" }],
			files: [],
			workOrders: [],
			notifications: [],
		};

		const catalog = buildInvestigationRcaCatalog(selected, evidence);

		expect(catalog.primaryAsset.name).toBe("Plant");
		expect(catalog.assetsAndEquipment).toHaveLength(1);
		expect(catalog.timeSeries).toEqual([
			{ space: "sp", externalId: "ts-1", name: "Flow" },
		]);
	});

	it("omits incidents, limsSamplePoints, limsResults, and equipmentTagLinks", () => {
		const catalog = buildInvestigationRcaCatalog(
			{
				space: "sp",
				externalId: "asset-1",
				name: "Pump 1",
			},
			{
				assets: [],
				files: [],
				timeSeries: [],
				workOrders: [],
				notifications: [],
			}
		);
		const keys = Object.keys(catalog);
		expect(keys).not.toContain("incidents");
		expect(keys).not.toContain("limsSamplePoints");
		expect(keys).not.toContain("limsResults");
		expect(keys).not.toContain("equipmentTagLinks");
		// Type-level check: none of the removed keys exist on RcaDataCatalog
		type RemovedKeys =
			| "incidents"
			| "limsSamplePoints"
			| "limsResults"
			| "equipmentTagLinks";
		type HasRemovedKey = Extract<keyof RcaDataCatalog, RemovedKeys>;
		const check: HasRemovedKey extends never ? true : false = true;
		expect(check).toBe(true);
	});

	it("preserves linkedAssetRefs, sourceCreatedTime, fileCategory, sourceUnit, parentRef, and path fields", () => {
		const selected: AssetSummary = {
			space: "sp",
			externalId: "plant",
			name: "Plant",
			path: ["plant"],
		};
		const evidence: ParsedEvidence = {
			assets: [
				{
					space: "sp",
					externalId: "unit-1",
					type: "asset",
					name: "Unit 1",
					path: ["plant", "unit-1"],
					parentRef: { space: "sp", externalId: "plant" },
				},
				{
					space: "sp",
					externalId: "eq-1",
					type: "equipment",
					name: "Pump",
					path: ["plant", "unit-1", "eq-1"],
					parentRef: { space: "sp", externalId: "unit-1" },
				},
			],
			timeSeries: [
				{
					space: "sp",
					externalId: "ts-1",
					name: "Flow",
					sourceUnit: "m3/h",
					linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
				},
			],
			files: [
				{
					space: "sp",
					externalId: "doc-1",
					name: "Manual",
					fileCategory: {
						space: "models",
						externalId: "cat-1",
						name: "Manuals",
					},
					linkedAssetRefs: [{ space: "sp", externalId: "unit-1" }],
				},
			],
			workOrders: [],
			notifications: [
				{
					space: "sp",
					externalId: "n-1",
					name: "Alarm",
					sourceCreatedTime: "2026-07-01T12:00:00Z",
					linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
				},
			],
		};

		const catalog = buildInvestigationRcaCatalog(selected, evidence);

		expect(catalog.primaryAsset.path).toEqual(["plant"]);
		expect(catalog.assetsAndEquipment).toEqual([
			{
				space: "sp",
				externalId: "unit-1",
				type: "functionalLocation",
				name: "Unit 1",
				path: ["plant", "unit-1"],
				parentRef: { space: "sp", externalId: "plant" },
			},
			{
				space: "sp",
				externalId: "eq-1",
				type: "equipment",
				name: "Pump",
				path: ["plant", "unit-1", "eq-1"],
				parentRef: { space: "sp", externalId: "unit-1" },
			},
		]);
		expect(catalog.timeSeries[0]).toEqual({
			space: "sp",
			externalId: "ts-1",
			name: "Flow",
			sourceUnit: "m3/h",
			linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
		});
		expect(catalog.files[0]).toEqual({
			space: "sp",
			externalId: "doc-1",
			name: "Manual",
			fileCategory: { space: "models", externalId: "cat-1", name: "Manuals" },
			linkedAssetRefs: [{ space: "sp", externalId: "unit-1" }],
		});
		expect(catalog.notifications[0]).toEqual({
			space: "sp",
			externalId: "n-1",
			name: "Alarm",
			sourceCreatedTime: "2026-07-01T12:00:00Z",
			linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
		});
	});
});

function minimalCatalog(
	overrides: Partial<RcaDataCatalog> = {}
): RcaDataCatalog {
	return {
		primaryAsset: { space: "sp", externalId: "plant", name: "Plant" },
		assetsAndEquipment: [],
		timeSeries: [],
		files: [],
		workOrders: [],
		notifications: [],
		...overrides,
	};
}

function catalogWithEquipmentHierarchy(): RcaDataCatalog {
	return minimalCatalog({
		primaryAsset: {
			space: "sp",
			externalId: "plant",
			name: "Plant",
			path: ["plant"],
		},
		assetsAndEquipment: [
			{
				space: "sp",
				externalId: "unit-1",
				type: "functionalLocation",
				name: "Unit 1",
				path: ["plant", "unit-1"],
				parentRef: { space: "sp", externalId: "plant" },
			},
			{
				space: "sp",
				externalId: "eq-1",
				type: "equipment",
				name: "Pump",
				parentRef: { space: "sp", externalId: "unit-1" },
			},
		],
		timeSeries: [
			{
				space: "sp",
				externalId: "ts-1",
				name: "Flow",
				linkedAssetRefs: [{ space: "sp", externalId: "eq-1" }],
			},
		],
	});
}
