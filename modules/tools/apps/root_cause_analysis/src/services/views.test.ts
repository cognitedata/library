import { describe, expect, it } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";

import { getViewPropertyKey, getViews, toDmsViewSource } from "./views";

describe(getViews.name, () => {
	it("defines view references with DMS-compatible shape", () => {
		for (const view of Object.values(getViews())) {
			expect(view.type).toBe("view");
			expect(view.space).toBeTruthy();
			expect(view.externalId).toBeTruthy();
			expect(view.version).toBeTruthy();
		}
	});

	it("targets Cognite Core and IDM notification views", () => {
		const views = getViews();
		expect(views.asset).toMatchObject({
			space: "cdf_cdm",
			externalId: "CogniteAsset",
			version: "v1",
		});
		expect(views.equipment).toEqual(views.asset);
		expect(views.file.externalId).toBe("CogniteFile");
		expect(views.timeSeries).toMatchObject({
			space: "cdf_cdm",
			externalId: "CogniteTimeSeries",
			version: "v1",
		});
		expect(views.notification).toMatchObject({
			space: "cdf_idm",
			externalId: "CogniteNotification",
			version: "v1",
		});
		expect(views.workOrder).toMatchObject({
			space: "cdf_idm",
			externalId: "CogniteMaintenanceOrder",
			version: "v1",
		});
	});

	it("reads references from the given config", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			dataModel: {
				views: {
					...base.dataModel.views,
					asset: { space: "my_space", externalId: "MyAsset", version: "v7" },
				},
			},
		});

		expect(getViews(config).asset).toEqual({
			type: "view",
			space: "my_space",
			externalId: "MyAsset",
			version: "v7",
		});
	});

	it("leaves out optional views that are not configured", () => {
		const views = getViews();
		expect(views.incident).toBeUndefined();
		expect(views.limsSamplePoint).toBeUndefined();
		expect(views.limsResult).toBeUndefined();
	});

	it("includes an optional view when it is configured", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			dataModel: {
				views: {
					...base.dataModel.views,
					incident: { space: "s", externalId: "Incident", version: "v1" },
				},
			},
		});

		expect(getViews(config).incident).toEqual({
			type: "view",
			space: "s",
			externalId: "Incident",
			version: "v1",
		});
	});
});

describe("view helpers", () => {
	it("toDmsViewSource returns only DMS-compatible view fields", () => {
		const { asset, equipment } = getViews();
		expect(toDmsViewSource(asset)).toEqual(asset);
		expect(toDmsViewSource(equipment)).toEqual(equipment);
		expect(toDmsViewSource(equipment)).not.toHaveProperty("entityLabel");
		expect(toDmsViewSource(equipment)).not.toHaveProperty("preview");
	});

	it("getViewPropertyKey formats externalId/version", () => {
		expect(getViewPropertyKey(getViews().asset)).toBe("CogniteAsset/v1");
	});
});
