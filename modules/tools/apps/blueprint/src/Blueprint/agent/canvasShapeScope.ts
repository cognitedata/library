import type { BlueprintDefinition } from "@/Blueprint/typings";
import { type OrnateExport, flattenOrnateExport } from "@/ornate/ornate";

export type OrnateNode = { attrs?: Record<string, unknown> };

export function ornateAttrs(node: OrnateNode): Record<string, unknown> {
  return node.attrs ?? {};
}

/** PDF / file page rows (shapeType or Konva group name FILE_URL). */
export function isCanvasFileOrPdfShape(attrs: Record<string, unknown>): boolean {
  const type = attrs.type;
  const name = attrs.name;
  if (type === "FILE_URL") return true;
  if (typeof name === "string" && name.trim() === "FILE_URL") return true;
  return false;
}

export function canvasAssetExternalId(attrs: Record<string, unknown>): string | undefined {
  const ext = attrs.coreAssetExternalId;
  if (ext == null) return undefined;
  const s = String(ext).trim();
  return s.length > 0 ? s : undefined;
}

export function canvasTimeseriesExternalId(attrs: Record<string, unknown>): string | undefined {
  const ext = attrs.coreTimeseriesExternalId;
  if (ext == null) return undefined;
  const s = String(ext).trim();
  return s.length > 0 ? s : undefined;
}

/** Konva class selector on diagram markup / TS tag rects — not a human-readable label. */
const KONVA_DRAWING_CLASS = "drawing";

/**
 * Human-readable label for evaluate_rule_group matches and report rows.
 * TS tag rects stamp `name: "drawing"` for Konva selectors; prefer coreTimeseriesName / externalId.
 */
export function resolveShapeMatchDisplayName(
  attrs: Record<string, unknown>,
  shapeIdFallback?: string
): string {
  const assetName = attrs.coreAssetName != null ? String(attrs.coreAssetName).trim() : "";
  if (assetName) return assetName;

  const tsExt = canvasTimeseriesExternalId(attrs);
  if (tsExt) {
    const tsName = attrs.coreTimeseriesName != null ? String(attrs.coreTimeseriesName).trim() : "";
    return tsName || tsExt;
  }

  const rawName = attrs.name != null ? String(attrs.name).trim() : "";
  if (rawName && rawName !== KONVA_DRAWING_CLASS) return rawName;

  const assetExt = canvasAssetExternalId(attrs);
  if (assetExt) return assetExt;

  if (shapeIdFallback?.trim()) return shapeIdFallback.trim();
  return rawName || "Unknown";
}

/**
 * Equipment/risk canvas rows per agent instructions:
 * KEEP attrs.name "drawing" OR asset-linked rows; DROP FILE_URL / PDF file rows.
 */
export function isEquipmentCanvasShape(node: OrnateNode): boolean {
  const attrs = ornateAttrs(node);
  if (isCanvasFileOrPdfShape(attrs)) return false;
  const name = typeof attrs.name === "string" ? attrs.name.trim() : "";
  if (name === "drawing") return true;
  return Boolean(canvasAssetExternalId(attrs));
}

/** Subset of equipment shapes that can join the enterprise Asset view (non-empty coreAssetExternalId). */
export function isEquipmentCanvasShapeWithAsset(node: OrnateNode): boolean {
  const attrs = ornateAttrs(node);
  if (isCanvasFileOrPdfShape(attrs)) return false;
  return Boolean(canvasAssetExternalId(attrs));
}

export function collectEquipmentAssetExternalIds(nodes: Iterable<OrnateNode>): string[] {
  const assets = new Set<string>();
  for (const n of nodes) {
    if (!isEquipmentCanvasShapeWithAsset(n)) continue;
    const id = canvasAssetExternalId(ornateAttrs(n));
    if (id) assets.add(id);
  }
  return [...assets].sort((a, b) => a.localeCompare(b));
}

export function collectTimeseriesExternalIdsFromNodes(nodes: Iterable<OrnateNode>): string[] {
  const timeseries = new Set<string>();
  for (const n of nodes) {
    const id = canvasTimeseriesExternalId(ornateAttrs(n));
    if (id) timeseries.add(id);
  }
  return [...timeseries].sort((a, b) => a.localeCompare(b));
}

export type CanvasScopeSummary = {
  totalShapes: number;
  equipmentShapeRows: number;
  equipmentShapesWithAssetId: number;
  uniqueEquipmentAssetIds: number;
  timeseriesShapeRows: number;
  uniqueTimeseriesExternalIds: number;
};

export function flattenBlueprintOrnate(
  blueprint: BlueprintDefinition | undefined,
  liveOrnate?: OrnateExport
): OrnateNode[] {
  if (!blueprint) return [];
  const ornate =
    liveOrnate !== undefined && liveOrnate !== null ? liveOrnate : blueprint.ornateShapes;
  return flattenOrnateExport(ornate) as OrnateNode[];
}

export function summarizeCanvasScope(
  blueprint: BlueprintDefinition | undefined,
  liveOrnate?: OrnateExport
): CanvasScopeSummary {
  const empty: CanvasScopeSummary = {
    totalShapes: 0,
    equipmentShapeRows: 0,
    equipmentShapesWithAssetId: 0,
    uniqueEquipmentAssetIds: 0,
    timeseriesShapeRows: 0,
    uniqueTimeseriesExternalIds: 0,
  };
  if (!blueprint) return empty;

  const flat = flattenBlueprintOrnate(blueprint, liveOrnate);
  let equipmentShapeRows = 0;
  let equipmentShapesWithAssetId = 0;
  let timeseriesShapeRows = 0;
  const tsIds = new Set<string>();

  for (const n of flat) {
    const attrs = ornateAttrs(n);
    if (canvasTimeseriesExternalId(attrs)) {
      timeseriesShapeRows += 1;
      tsIds.add(canvasTimeseriesExternalId(attrs)!);
    }
    if (!isEquipmentCanvasShape(n)) continue;
    equipmentShapeRows += 1;
    if (isEquipmentCanvasShapeWithAsset(n)) equipmentShapesWithAssetId += 1;
  }

  for (const tag of blueprint.timeSeriesTags || []) {
    const ref = tag.timeSeriesReference as { externalId?: unknown } | undefined;
    const ext = ref?.externalId;
    if (ext != null && String(ext).trim()) tsIds.add(String(ext).trim());
  }

  const uniqueEquipmentAssetIds = collectEquipmentAssetExternalIds(flat).length;

  return {
    totalShapes: flat.length,
    equipmentShapeRows,
    equipmentShapesWithAssetId,
    uniqueEquipmentAssetIds,
    timeseriesShapeRows,
    uniqueTimeseriesExternalIds: tsIds.size,
  };
}

export function blueprintCanvasResourceAllowLists(
  blueprint: BlueprintDefinition | undefined,
  liveOrnate?: OrnateExport
): {
  assetExternalIds: string[];
  timeseriesExternalIds: string[];
} {
  if (!blueprint) {
    return { assetExternalIds: [], timeseriesExternalIds: [] };
  }
  const flat = flattenBlueprintOrnate(blueprint, liveOrnate);
  const assetExternalIds = collectEquipmentAssetExternalIds(flat);
  const timeseriesExternalIds = collectTimeseriesExternalIdsFromNodes(flat);
  for (const tag of blueprint.timeSeriesTags || []) {
    const ref = tag.timeSeriesReference as { externalId?: unknown } | undefined;
    const ext = ref?.externalId;
    if (ext != null && String(ext).trim()) {
      const id = String(ext).trim();
      if (!timeseriesExternalIds.includes(id)) timeseriesExternalIds.push(id);
    }
  }
  timeseriesExternalIds.sort((a, b) => a.localeCompare(b));
  return { assetExternalIds, timeseriesExternalIds };
}
