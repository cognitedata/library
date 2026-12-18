import { describe, expect, it } from "vitest";
import { getInstanceKindView, getRelatedAssetView } from "@/services/cdfViews";
import { defined } from "@/test/defined";
import type { CanvasItem } from "../types";
import {
	buildFilterForFdmPlacement,
	buildFiltersContextFromPlacements,
	mergeCanvasContext,
} from "./canvas-context";

function fdmItem(overrides: Partial<CanvasItem> = {}): CanvasItem {
	return {
		type: "fdmInstance",
		containerId: "FdmInstanceContainerReference",
		instanceExternalId: "inst-1",
		instanceSpace: "sp",
		viewExternalId: getInstanceKindView("workOrder").externalId,
		viewSpace: getInstanceKindView("workOrder").space,
		viewVersion: getInstanceKindView("workOrder").version,
		label: "WO-1",
		...overrides,
	};
}

describe(buildFilterForFdmPlacement.name, () => {
	it("builds a FILTERS entry for views with canvas display properties", () => {
		const filter = buildFilterForFdmPlacement("card-id", fdmItem());

		expect(filter).toEqual({
			properties: [
				...defined(getInstanceKindView("workOrder").canvas).displayProperties,
			],
			containerId: "card-id",
			appliesToInstanceType: {
				source: "fdm",
				viewSpace: getInstanceKindView("workOrder").space,
				viewVersion: getInstanceKindView("workOrder").version,
				viewExternalId: getInstanceKindView("workOrder").externalId,
			},
		});
	});

	it("returns null for annotations and views without canvas display config", () => {
		expect(
			buildFilterForFdmPlacement("card-id", {
				type: "CanvasAnnotation",
				containerId: "CanvasAnnotation",
				annotationType: "stickyAnnotation",
			})
		).toBeNull();

		expect(
			buildFilterForFdmPlacement(
				"card-id",
				fdmItem({
					viewSpace: "CRE-ALL-ALL-DMD",
					viewExternalId: "BaseFile",
					viewVersion: "0_6_10",
				})
			)
		).toBeNull();
	});
});

describe(buildFiltersContextFromPlacements.name, () => {
	it("wraps filters in a FILTERS context entry", () => {
		const context = buildFiltersContextFromPlacements([
			{
				nodeInstanceId: "asset-card",
				item: fdmItem({
					viewExternalId: getRelatedAssetView("asset").externalId,
					viewSpace: getRelatedAssetView("asset").space,
					viewVersion: getRelatedAssetView("asset").version,
				}),
			},
		]);

		expect(context).toEqual([
			{
				type: "FILTERS",
				payload: {
					filters: [
						expect.objectContaining({
							containerId: "asset-card",
							properties: [
								...defined(getRelatedAssetView("asset").canvas)
									.displayProperties,
							],
						}),
					],
				},
			},
		]);
	});
});

describe(mergeCanvasContext.name, () => {
	it("merges new filters into an existing FILTERS entry", () => {
		const merged = mergeCanvasContext(
			[
				{
					type: "FILTERS",
					payload: {
						filters: [
							{
								properties: ["name"],
								containerId: "existing",
								appliesToInstanceType: {
									source: "fdm",
									viewSpace: "cdf_cdm",
									viewVersion: "v1",
									viewExternalId: "CogniteAsset",
								},
							},
						],
					},
				},
			],
			buildFiltersContextFromPlacements([
				{ nodeInstanceId: "new-card", item: fdmItem() },
			])
		);

		const filtersEntry = merged.find(
			(entry) =>
				typeof entry === "object" &&
				entry !== null &&
				(entry as { type?: string }).type === "FILTERS"
		) as { payload: { filters: Array<{ containerId: string }> } };

		expect(filtersEntry.payload.filters).toHaveLength(2);
		expect(filtersEntry.payload.filters[1]?.containerId).toBe("new-card");
	});
});
