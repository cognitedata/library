import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithOptionalViews,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import { buildLimsResultsSection } from "./rcaCanvasLimsSection";

function minimalCatalog(
	overrides: Partial<RcaDataCatalog> = {}
): RcaDataCatalog {
	return {
		primaryAsset: { space: "cdf_cdm", externalId: "pump-1" },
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

// The shipped config leaves the optional incident and LIMS views out; these tests need them.
beforeEach(() => installAppConfig(createMockAppConfigWithOptionalViews()));
afterEach(() => installAppConfig(createMockAppConfig()));

describe(buildLimsResultsSection.name, () => {
	it("returns empty section when no LIMS results are grouped", () => {
		expect(buildLimsResultsSection(minimalCatalog(), 0)).toEqual({
			items: [],
			sectionHeight: 0,
		});
	});

	it("returns an empty section when the LIMS views are not configured", () => {
		installAppConfig(createMockAppConfig());
		const catalog = minimalCatalog({
			limsSamplePoints: [{ space: "lims", externalId: "sp-1", name: "A" }],
			limsResults: [
				{
					space: "lims",
					externalId: "r-1",
					name: "Iron",
					sourceSamplePoint: { space: "lims", externalId: "sp-1" },
				},
			],
		});

		expect(buildLimsResultsSection(catalog, 0)).toEqual({
			items: [],
			sectionHeight: 0,
		});
	});

	it("builds sample point rows with result cards", () => {
		const catalog = minimalCatalog({
			limsSamplePoints: [
				{ space: "lims", externalId: "sp-1", name: "Sample A" },
			],
			limsResults: [
				{
					space: "lims",
					externalId: "r-1",
					name: "Iron",
					sourceSamplePoint: { space: "lims", externalId: "sp-1" },
					outOfRange: true,
				},
			],
		});

		const result = buildLimsResultsSection(catalog, 10);
		const sectionHeader = result.items.find(
			(item) =>
				item.type === "CanvasAnnotation" &&
				item.properties?.text === "LIMS results"
		);
		const labels = result.items
			.map((item) => item.label)
			.filter((label): label is string => typeof label === "string");

		expect(sectionHeader).toBeDefined();
		expect(labels.some((label) => label.includes("Iron (OOS)"))).toBe(true);
		expect(result.sectionHeight).toBeGreaterThan(0);
	});
});
