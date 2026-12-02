import { describe, expect, it } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";

import {
	getCanvasAnnotationViewId,
	getCanvasConfig,
	getCanvasInstanceViewId,
	getCanvasViewId,
	getViewKey,
	viewIdToSource,
} from "./config";

function createRelocatedCanvasConfig() {
	const base = createMockAppConfig();
	return createMockAppConfig({
		canvas: {
			schemaSpace: "my_canvas_schema",
			instanceSpace: "my_canvas_instances",
			canvasView: {
				space: "my_canvas_schema",
				externalId: "MyCanvas",
				version: "v9",
			},
			instanceView: {
				space: "my_canvas_schema",
				externalId: "MyInstanceRef",
				version: "v2",
			},
			annotationView: {
				space: "my_canvas_schema",
				externalId: "MyAnnotation",
				version: "v3",
			},
		},
		dataModel: {
			views: {
				...base.dataModel.views,
				file: { space: "my_core", externalId: "MyFile", version: "v4" },
			},
		},
	});
}

describe(getCanvasViewId.name, () => {
	it("has the correct space and externalId", () => {
		expect(getCanvasViewId().space).toBe("cdf_industrial_canvas");
		expect(getCanvasViewId().externalId).toBe("Canvas");
	});

	it("follows the canvas view of the given config", () => {
		expect(getCanvasViewId(createRelocatedCanvasConfig())).toEqual({
			type: "view",
			space: "my_canvas_schema",
			externalId: "MyCanvas",
			version: "v9",
		});
	});
});

describe(getCanvasInstanceViewId.name, () => {
	it("has the correct externalId", () => {
		expect(getCanvasInstanceViewId().externalId).toBe(
			"FdmInstanceContainerReference"
		);
	});
});

describe(getCanvasAnnotationViewId.name, () => {
	it("follows the annotation view of the given config", () => {
		expect(
			getCanvasAnnotationViewId(createRelocatedCanvasConfig())
		).toMatchObject({
			externalId: "MyAnnotation",
			version: "v3",
		});
	});
});

describe(getCanvasConfig.name, () => {
	it("has the expected canvas spaces and containers", () => {
		const config = getCanvasConfig();
		expect(config.canvasSpaceCanvas).toBe("cdf_industrial_canvas");
		expect(config.canvasSpaceInstance).toBe("IndustrialCanvasInstanceSpace");
		expect(config.canvasContainerCanvas).toBe("Canvas");
		expect(config.canvasInstanceContainerId).toBe(
			"FdmInstanceContainerReference"
		);
		expect(config.canvasAnnotationContainerId).toBe("CanvasAnnotation");
	});

	it("resourceViews contains file and timeseries with full ViewIds", () => {
		const { resourceViews, assetView } = getCanvasConfig();
		expect(resourceViews.file).toMatchObject({
			space: "cdf_cdm",
			externalId: "CogniteFile",
		});
		expect(resourceViews.timeseries).toMatchObject({
			externalId: "CogniteTimeSeries",
		});
		expect(assetView).toMatchObject({
			externalId: "CogniteAsset",
			version: "v1",
		});
	});

	it("follows the canvas and view sections of the given config", () => {
		const config = getCanvasConfig(createRelocatedCanvasConfig());
		expect(config).toMatchObject({
			canvasSpaceCanvas: "my_canvas_schema",
			canvasSpaceInstance: "my_canvas_instances",
			canvasContainerCanvas: "MyCanvas",
			canvasInstanceContainerId: "MyInstanceRef",
			canvasAnnotationContainerId: "MyAnnotation",
		});
		expect(config.resourceViews.file).toMatchObject({
			space: "my_core",
			externalId: "MyFile",
		});
	});
});
describe("viewIdToSource", () => {
	it("wraps viewId in the source structure", () => {
		const viewId = { space: "sp", externalId: "MyView", version: "v1" };
		const result = viewIdToSource(viewId);
		expect(result.source.type).toBe("view");
		expect(result.source.space).toBe("sp");
		expect(result.source.externalId).toBe("MyView");
		expect(result.source.version).toBe("v1");
	});
});

describe("getViewKey", () => {
	it("returns externalId/version format", () => {
		const key = getViewKey({
			space: "sp",
			externalId: "MyView",
			version: "v2",
			type: "view",
		});
		expect(key).toBe("MyView/v2");
	});
});
