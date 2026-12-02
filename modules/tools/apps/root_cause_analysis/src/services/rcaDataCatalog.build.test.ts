import { describe, expect, it } from "vitest";
import { resolveAppConfig } from "@/app-config/load";

import {
	buildRcaCanvasFileLimitWarning,
	buildRcaDataCatalog,
	parseAssetPath,
} from "./rcaDataCatalog";

const MAX_RCA_CANVAS_FILES = resolveAppConfig().limits.canvasMaxFiles;

type SourceRefs = Parameters<typeof buildRcaDataCatalog>[1];

const emptyRefs: SourceRefs = {
	assets: [],
	timeSeries: [],
	files: [],
	workOrders: [],
	notifications: [],
	incidents: [],
	limsSamplePoints: [],
	limsResults: [],
	limitsMap: {},
};

const primary = { space: "sp", external_id: "pump-1", properties: {} };

describe(buildRcaDataCatalog.name, () => {
	it("names the primary asset from its name, else its description, else leaves it unnamed", () => {
		expect(
			buildRcaDataCatalog(
				{ ...primary, properties: { name: "Pump" } },
				emptyRefs
			).primaryAsset.name
		).toBe("Pump");
		expect(
			buildRcaDataCatalog(
				{ ...primary, properties: { description: "Feed pump" } },
				emptyRefs
			).primaryAsset.name
		).toBe("Feed pump");
		expect(buildRcaDataCatalog(primary, emptyRefs).primaryAsset).toEqual({
			space: "sp",
			externalId: "pump-1",
		});
	});

	it("normalises the primary and related asset paths and parents", () => {
		const catalog = buildRcaDataCatalog(primary, {
			...emptyRefs,
			assets: [
				{
					space: "sp",
					externalId: "child",
					entityType: "asset",
					properties: {
						parent: { space: "sp", externalId: "unit" },
						path: ["root", "unit"],
					},
				},
				{
					space: "sp",
					externalId: "orphan",
					entityType: "asset",
					properties: {},
				},
			],
		});

		expect(catalog.primaryAsset).not.toHaveProperty("path");
		expect(catalog.assetsAndEquipment[0]).toMatchObject({
			externalId: "child",
			parentRef: { space: "sp", externalId: "unit" },
			path: ["root", "unit"],
		});
		expect(catalog.assetsAndEquipment[1]).not.toHaveProperty("parentRef");
		expect(catalog.assetsAndEquipment[1]).not.toHaveProperty("path");
	});

	it("keeps only the useful fields of each instance", () => {
		const catalog = buildRcaDataCatalog(primary, {
			...emptyRefs,
			timeSeries: [
				{
					space: "sp",
					externalId: "ts-full",
					name: "Pressure",
					description: "Discharge",
					sourceUnit: "  bar ",
					properties: {
						sourceCreatedTime: "2026-01-01T00:00:00Z",
						functionalLocation: { space: "sp", externalId: "floc-1" },
					},
					linkedAssetRefs: [{ space: "sp", externalId: "tag-1" }],
					fileCategory: { space: "sp", externalId: "manuals", name: "Manuals" },
				},
				{
					space: "sp",
					externalId: "ts-props-unit",
					properties: { sourceUnit: " degC " },
				},
				{
					space: "sp",
					externalId: "ts-engunits",
					properties: { engunits: "rpm", sourceCreatedTime: "  " },
				},
				{
					space: "sp",
					externalId: "ts-dup-floc",
					properties: {
						sourceUnit: "  ",
						engunits: 5,
						functionalLocation: { space: "sp", externalId: "floc-1" },
					},
					linkedAssetRefs: [{ space: "sp", externalId: "floc-1" }],
				},
			],
		});

		const [full, propsUnit, engunits, dup] = catalog.timeSeries;
		expect(full).toMatchObject({
			name: "Pressure",
			description: "Discharge",
			sourceUnit: "bar",
			sourceCreatedTime: "2026-01-01T00:00:00Z",
			fileCategory: { externalId: "manuals" },
		});
		expect(full.linkedAssetRefs).toEqual([
			{ space: "sp", externalId: "tag-1" },
			{ space: "sp", externalId: "floc-1" },
		]);
		expect(propsUnit.sourceUnit).toBe("degC");
		expect(engunits.sourceUnit).toBe("rpm");
		expect(engunits).not.toHaveProperty("sourceCreatedTime");
		expect(dup).not.toHaveProperty("sourceUnit");
		expect(dup.linkedAssetRefs).toEqual([
			{ space: "sp", externalId: "floc-1" },
		]);
	});

	it("copies LIMS result details only when present", () => {
		const catalog = buildRcaDataCatalog(primary, {
			...emptyRefs,
			limsResults: [
				{
					space: "sp",
					externalId: "res-1",
					properties: {
						value: 4.2,
						rawResult: "4.2",
						onSpec: true,
						outOfRange: false,
					},
					sourceSamplePoint: { space: "sp", externalId: "sp-1" },
				},
				{ space: "sp", externalId: "res-2", properties: {} },
			],
		});

		expect(catalog.limsResults[0]).toMatchObject({
			value: 4.2,
			rawResult: "4.2",
			onSpec: true,
			outOfRange: false,
			sourceSamplePoint: { externalId: "sp-1" },
		});
		expect(catalog.limsResults[1]).not.toHaveProperty("value");
		expect(catalog.limsResults[1]).not.toHaveProperty("onSpec");
		expect(catalog.limsResults[1]).not.toHaveProperty("sourceSamplePoint");
	});
});

describe(parseAssetPath.name, () => {
	it("keeps string and reference segments and drops blanks and other values", () => {
		expect(
			parseAssetPath(["root", { space: "sp", externalId: "unit" }, "  ", 7])
		).toEqual(["root", "unit"]);
	});

	it("returns undefined for anything that is not a non-empty list with usable segments", () => {
		expect(parseAssetPath(undefined)).toBeUndefined();
		expect(parseAssetPath([])).toBeUndefined();
		expect(parseAssetPath(["  ", 3])).toBeUndefined();
	});
});

describe(buildRcaCanvasFileLimitWarning.name, () => {
	it("only warns above the limit and says how many files to remove", () => {
		expect(buildRcaCanvasFileLimitWarning(MAX_RCA_CANVAS_FILES)).toBeNull();
		expect(buildRcaCanvasFileLimitWarning(MAX_RCA_CANVAS_FILES + 3)).toContain(
			"remove at least 3"
		);
		expect(buildRcaCanvasFileLimitWarning(12, 10)).toContain(
			"at most 10 files"
		);
	});
});
