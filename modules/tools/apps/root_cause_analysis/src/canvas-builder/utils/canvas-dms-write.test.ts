import { describe, expect, it } from "vitest";
import type { CanvasConfig, CanvasItem } from "../types";
import {
	type CanvasDmsInstance,
	type CanvasDmsInstanceRef,
	toDeleteItems,
	toUpsertItems,
} from "./canvas-dms-write";
import { createCanvasEdge, createCanvasNode } from "./canvas-helpers";

describe("canvas-dms-write", () => {
	describe("toUpsertItems", () => {
		it("returns an empty array for empty input", () => {
			expect(toUpsertItems([])).toEqual([]);
		});

		it("preserves node and edge payloads in order", () => {
			const config = createMockCanvasConfig();
			const item: CanvasItem = {
				type: "fdmInstance",
				containerId: config.canvasInstanceContainerId,
				instanceExternalId: "asset-1",
				instanceSpace: "sp_data",
				viewExternalId: "CogniteAsset",
				viewSpace: "cdf_cdm",
				viewVersion: "v1",
				x: 10,
				y: 20,
				width: 600,
				height: 400,
			};
			const node = createCanvasNode("canvas-1", "inst-1", item, config);
			expect(node).not.toBeNull();
			if (!node) return;

			const edge = createCanvasEdge(
				"canvas-1",
				"inst-1",
				node.externalId,
				item,
				config
			);
			const input: CanvasDmsInstance[] = [node, edge];

			const result = toUpsertItems(input);

			expect(result).toBe(input);
			expect(result).toHaveLength(2);
			expect(result[0]).toEqual(node);
			expect(result[1]).toEqual(edge);
		});
	});

	describe("toDeleteItems", () => {
		it("returns an empty array for empty input", () => {
			expect(toDeleteItems([])).toEqual([]);
		});

		it("preserves node and edge instance references", () => {
			const refs: CanvasDmsInstanceRef[] = [
				{
					instanceType: "node",
					space: "sp_canvas_instance",
					externalId: "node-1",
				},
				{
					instanceType: "edge",
					space: "sp_canvas_instance",
					externalId: "edge-1",
				},
			];

			const result = toDeleteItems(refs);

			expect(result).toBe(refs);
			expect(result).toEqual(refs);
		});
	});
});

function createMockCanvasConfig(): CanvasConfig {
	return {
		canvasSpaceCanvas: "sp_canvas",
		canvasSpaceInstance: "sp_canvas_instance",
		canvasContainerCanvas: "Canvas",
		canvasInstanceContainerId: "CanvasInstance",
		canvasAnnotationContainerId: "CanvasAnnotation",
		assetView: {
			type: "view",
			space: "cdf_cdm",
			externalId: "CogniteAsset",
			version: "v1",
		},
		resourceViews: {},
	};
}
