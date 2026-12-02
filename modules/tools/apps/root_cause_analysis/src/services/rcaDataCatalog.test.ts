import { describe, expect, it } from "vitest";
import { createMockAppConfigWithLimits } from "@/__mocks__/app-config";
import { resolveAppConfig } from "@/app-config/load";
import type { CachedSourceRefs } from "@/hooks/useCachedSourceRefs";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import type { EnrichedInstance } from "@/services/fetchInstanceDetails";
import type { ResolvedAssetResult } from "@/services/notificationAssetAgent";
import type { EnrichedRelatedAsset } from "@/services/relatedAssets";
import { defined } from "@/test/defined";
import type { AssetSummary } from "@/types/asset";
import {
	buildInvestigationRcaCatalog,
	buildRcaCanvasFileLimitWarning,
	buildRcaDataCatalog,
	buildTimeSeriesFlocDisplayRows,
	catalogInstanceKey,
	catalogPrimaryKey,
	collectFlocFiles,
	collectFlocTimeSeries,
	computePathDistanceFromPrimary,
	flocDisplayLabel,
	formatRcaDataCatalogForPrompt,
	formatTimeSeriesForSelectionPrompt,
	getAllFlocsInCatalog,
	getDirectChildFlocs,
	getEquipmentPairsForFloc,
	groupLimsResultsBySamplePoint,
	parseAssetPath,
	partitionIncidentsAcrossFlocs,
	partitionResourcesAcrossFlocs,
	partitionResourcesForFloc,
	type RcaDataCatalog,
	sortFlocsByPathDistance,
} from "./rcaDataCatalog";

const MAX_RCA_CANVAS_FILES = resolveAppConfig().limits.canvasMaxFiles;

describe(parseAssetPath.name, () => {
	it("returns undefined for empty or non-array values", () => {
		expect(parseAssetPath(undefined)).toBeUndefined();
		expect(parseAssetPath([])).toBeUndefined();
		expect(parseAssetPath("not-array")).toBeUndefined();
	});

	it("normalizes string segments and direct refs", () => {
		expect(parseAssetPath([" plant ", "unit"])).toEqual(["plant", "unit"]);
		expect(
			parseAssetPath([{ space: "sp", externalId: "seg-a" }, "seg-b"])
		).toEqual(["seg-a", "seg-b"]);
	});
});

describe(catalogInstanceKey.name, () => {
	it("joins space and externalId", () => {
		expect(catalogInstanceKey("sp", "asset-1")).toBe("sp:asset-1");
	});
});

describe(buildRcaCanvasFileLimitWarning.name, () => {
	it("returns null when within limit", () => {
		expect(buildRcaCanvasFileLimitWarning(10)).toBeNull();
		expect(buildRcaCanvasFileLimitWarning(MAX_RCA_CANVAS_FILES)).toBeNull();
	});

	it("describes excess files when over limit", () => {
		const warning = buildRcaCanvasFileLimitWarning(85);
		expect(warning).toContain(`${MAX_RCA_CANVAS_FILES} files`);
		expect(warning).toContain("remove at least 5");
	});
});

describe(buildRcaDataCatalog.name, () => {
	it("maps resolved asset and caps related resources", () => {
		const resolved = {
			space: "sp",
			external_id: "plant",
			properties: {
				name: "Main Plant",
				path: ["plant", "unit-a"],
			},
		} as unknown as ResolvedAssetResult;

		const sourceRefs = emptyCachedSourceRefs({
			assets: [
				relatedAsset({
					externalId: "unit-a",
					entityType: "floc",
					properties: {
						parent: { space: "sp", externalId: "plant" },
						path: ["plant", "unit-a"],
					},
				}),
			],
			timeSeries: [enrichedInstance("ts-1")],
			files: Array.from({ length: MAX_RCA_CANVAS_FILES + 3 }, (_, i) =>
				enrichedInstance(`file-${i}`)
			),
		});

		const catalog = buildRcaDataCatalog(resolved, sourceRefs);

		expect(catalog.primaryAsset).toEqual({
			space: "sp",
			externalId: "plant",
			name: "Main Plant",
			path: ["plant", "unit-a"],
		});
		expect(catalog.timeSeries).toHaveLength(1);
		expect(catalog.files).toHaveLength(MAX_RCA_CANVAS_FILES);
		expect(catalog.assetsAndEquipment[0]?.parentRef).toEqual({
			space: "sp",
			externalId: "plant",
		});
	});
});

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
			{ space: "sp", externalId: "tag-1", name: "FT-101" },
		]);
	});
});

describe(groupLimsResultsBySamplePoint.name, () => {
	it("groups results under matching sample points", () => {
		const catalog = minimalCatalog({
			limsSamplePoints: [{ space: "sp", externalId: "sp-1", name: "Inlet" }],
			limsResults: [
				{
					space: "sp",
					externalId: "r-2",
					sourceSamplePoint: { space: "sp", externalId: "sp-1" },
				},
				{
					space: "sp",
					externalId: "r-1",
					sourceSamplePoint: { space: "sp", externalId: "sp-1" },
				},
			],
		});

		const grouped = groupLimsResultsBySamplePoint(catalog);

		expect(grouped).toHaveLength(1);
		expect(grouped[0]?.results.map((r) => r.externalId)).toEqual([
			"r-1",
			"r-2",
		]);
	});
});

describe(getDirectChildFlocs.name, () => {
	it("returns functional locations whose parent is the primary asset", () => {
		const catalog = catalogWithEquipmentHierarchy();

		expect(getDirectChildFlocs(catalog).map((f) => f.externalId)).toEqual([
			"unit-1",
		]);
	});
});

describe(getEquipmentPairsForFloc.name, () => {
	it("pairs tags and equipment via equipmentTagLinks", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const flocRef = { space: "sp", externalId: "unit-1" };

		const pairs = getEquipmentPairsForFloc(catalog, flocRef);

		expect(pairs).toHaveLength(1);
		expect(pairs[0]?.tag.externalId).toBe("tag-1");
		expect(pairs[0]?.equipment.externalId).toBe("eq-1");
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
	it("assigns time series to equipment rows when linked to tags", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const floc = defined(
			catalog.assetsAndEquipment.find((a) => a.externalId === "unit-1")
		);
		const assignedKeys = new Set<string>();

		const partition = partitionResourcesForFloc(catalog, floc, assignedKeys);

		expect(partition.equipmentRows[0]?.resources[0]?.externalId).toBe("ts-1");
		expect(assignedKeys.has(catalogInstanceKey("sp", "ts-1"))).toBe(true);
	});
});

describe(partitionResourcesAcrossFlocs.name, () => {
	it("assigns each resource to a single floc partition", () => {
		const catalog = catalogWithEquipmentHierarchy();
		const partitions = partitionResourcesAcrossFlocs(catalog);

		const unitKey = catalogInstanceKey("sp", "unit-1");
		const plantKey = catalogPrimaryKey(catalog);

		expect(partitions.get(unitKey)?.equipmentRows[0]?.resources).toHaveLength(
			1
		);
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

describe(partitionIncidentsAcrossFlocs.name, () => {
	it("partitions incidents by linked asset refs", () => {
		const catalog = minimalCatalog({
			incidents: [
				{
					space: "sp",
					externalId: "inc-1",
					linkedAssetRefs: [{ space: "sp", externalId: "plant" }],
				},
			],
		});

		const partitions = partitionIncidentsAcrossFlocs(catalog);
		const plantKey = catalogPrimaryKey(catalog);

		expect(partitions.get(plantKey)?.map((i) => i.externalId)).toEqual([
			"inc-1",
		]);
	});
});

describe(flocDisplayLabel.name, () => {
	it("prefers trimmed name over externalId", () => {
		expect(
			flocDisplayLabel({ space: "sp", externalId: "x", name: "  Unit A  " })
		).toBe("Unit A");
		expect(flocDisplayLabel({ space: "sp", externalId: "x" })).toBe("x");
	});
});

describe(buildTimeSeriesFlocDisplayRows.name, () => {
	it("places orphan time series on the primary floc row", () => {
		const resolved: ResolvedAssetResult = {
			space: "sp",
			external_id: "plant",
			properties: { name: "Plant" },
		};
		const assets: EnrichedRelatedAsset[] = [
			relatedAsset({
				externalId: "unit-1",
				entityType: "floc",
				properties: {
					parent: { space: "sp", externalId: "plant" },
				},
			}),
		];
		const timeSeries: EnrichedInstance[] = [
			{
				...enrichedInstance("ts-linked"),
				linkedAssetRefs: [{ space: "sp", externalId: "unit-1" }],
			},
			enrichedInstance("ts-orphan"),
		];

		const rows = buildTimeSeriesFlocDisplayRows(resolved, timeSeries, assets);

		expect(rows.map((r) => r.label)).toEqual(["Plant", "unit-1"]);
		expect(rows[0]?.items.map((ts) => ts.externalId)).toEqual(["ts-orphan"]);
		expect(rows[1]?.items.map((ts) => ts.externalId)).toEqual(["ts-linked"]);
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
		expect(catalog.incidents).toEqual([]);
	});
});

function emptyCachedSourceRefs(
	overrides: Partial<CachedSourceRefs> = {}
): CachedSourceRefs {
	return {
		assets: [],
		timeSeries: [],
		files: [],
		workOrders: [],
		notifications: [],
		incidents: [],
		limsSamplePoints: [],
		limsResults: [],
		limitsMap: {},
		...overrides,
	};
}

function enrichedInstance(externalId: string): EnrichedInstance {
	return {
		space: "sp",
		externalId,
		properties: {},
	};
}

function relatedAsset(
	overrides: Partial<EnrichedRelatedAsset> &
		Pick<EnrichedRelatedAsset, "externalId">
): EnrichedRelatedAsset {
	return {
		space: "sp",
		entityType: "floc",
		name: overrides.externalId,
		properties: {},
		...overrides,
	};
}

function minimalCatalog(
	overrides: Partial<RcaDataCatalog> = {}
): RcaDataCatalog {
	return {
		primaryAsset: { space: "sp", externalId: "plant", name: "Plant" },
		assetsAndEquipment: [],
		equipmentTagLinks: [],
		timeSeries: [],
		files: [],
		workOrders: [],
		notifications: [],
		incidents: [],
		limsSamplePoints: [],
		limsResults: [],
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
				externalId: "tag-1",
				type: "equipmentTag",
				name: "FT-101",
				parentRef: { space: "sp", externalId: "unit-1" },
			},
			{
				space: "sp",
				externalId: "eq-1",
				type: "equipment",
				name: "Pump",
				parentRef: { space: "sp", externalId: "unit-1" },
			},
		],
		equipmentTagLinks: [
			{
				equipmentSpace: "sp",
				equipmentExternalId: "eq-1",
				tagSpace: "sp",
				tagExternalId: "tag-1",
			},
		],
		timeSeries: [
			{
				space: "sp",
				externalId: "ts-1",
				name: "Flow",
				linkedAssetRefs: [{ space: "sp", externalId: "tag-1" }],
			},
		],
	});
}

describe("catalog limits from the config", () => {
	it("caps each resource list at the configured limit", () => {
		const resolved = {
			space: "sp",
			external_id: "plant",
			properties: { name: "Main Plant" },
		} as unknown as ResolvedAssetResult;
		const sourceRefs = emptyCachedSourceRefs({
			timeSeries: Array.from({ length: 4 }, (_, i) =>
				enrichedInstance(`ts-${i}`)
			),
			files: Array.from({ length: 4 }, (_, i) => enrichedInstance(`file-${i}`)),
			workOrders: Array.from({ length: 4 }, (_, i) =>
				enrichedInstance(`wo-${i}`)
			),
			notifications: Array.from({ length: 4 }, (_, i) =>
				enrichedInstance(`n-${i}`)
			),
		});
		const config = createMockAppConfigWithLimits({
			catalogMaxTimeSeries: 1,
			canvasMaxFiles: 2,
			catalogMaxWorkOrders: 3,
			catalogMaxNotifications: 1,
		});

		const catalog = buildRcaDataCatalog(resolved, sourceRefs, config);

		expect(catalog.timeSeries).toHaveLength(1);
		expect(catalog.files).toHaveLength(2);
		expect(catalog.workOrders).toHaveLength(3);
		expect(catalog.notifications).toHaveLength(1);
	});

	it("uses the configured file limit in the warning", () => {
		const config = createMockAppConfigWithLimits({ canvasMaxFiles: 3 });

		expect(buildRcaCanvasFileLimitWarning(3, undefined, config)).toBeNull();
		expect(buildRcaCanvasFileLimitWarning(5, undefined, config)).toContain(
			"at most 3 files"
		);
	});
});
