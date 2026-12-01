/**
 * Canvas builder
 *
 * Framework-agnostic helpers that create and populate Industrial Canvases in CDF.
 * Vendored from the Work Package Generator and pruned to what the RCA app uses.
 * See README.md in this folder.
 */

export { DEFAULT_CANVAS_CONFIG } from "./config";
export {
	appendPlacedCanvasItems,
	createEmptyCanvas,
	findCanvasesByNamePrefix,
	resetCanvasShell,
	resolveCanvasFusionLink,
	selectUniqueCanvasName,
	uniqueCanvasName,
} from "./services/canvas-builder";
export type { ColumnLayoutEntry } from "./services/canvas-layout";

export type { CanvasSummary } from "./types";
