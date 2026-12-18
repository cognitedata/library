import { describe, expect, it } from "vitest";

import * as canvasBuilder from "./index";

describe("canvas-builder public surface", () => {
	it("exports only what the RCA app imports", () => {
		expect(Object.keys(canvasBuilder).sort()).toEqual([
			"appendPlacedCanvasItems",
			"createEmptyCanvas",
			"findCanvasesByNamePrefix",
			"getCanvasConfig",
			"resetCanvasShell",
			"resolveCanvasFusionLink",
			"selectUniqueCanvasName",
			"uniqueCanvasName",
		]);
	});
});
