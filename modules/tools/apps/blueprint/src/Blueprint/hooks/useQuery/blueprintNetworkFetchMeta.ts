import type { OrnateExport } from "@/ornate";

/** Latest shape counts from the most recent successful network `load()` per blueprint id. */
const latestNetworkTsCountByBlueprintId = new Map<string, number>();
const latestNetworkFlatShapeCountByBlueprintId = new Map<string, number>();

type OrnateShapeLike = {
  attrs?: { coreTimeseriesExternalId?: unknown };
  children?: OrnateShapeLike[];
};

function countFlatOrnateShapes(shapes: OrnateShapeLike[] | undefined): number {
  let count = 0;
  const walk = (nodes: OrnateShapeLike[] | undefined): void => {
    for (const node of nodes ?? []) {
      count += 1;
      if (node.children?.length) walk(node.children);
    }
  };
  walk(shapes);
  return count;
}

function countCanvasTsInOrnate(shapes: OrnateShapeLike[] | undefined): number {
  const ids = new Set<string>();
  const walk = (nodes: OrnateShapeLike[] | undefined): void => {
    for (const node of nodes ?? []) {
      const ext = node.attrs?.coreTimeseriesExternalId;
      if (ext != null && String(ext).trim() !== "") ids.add(String(ext).trim());
      if (node.children?.length) walk(node.children);
    }
  };
  walk(shapes);
  return ids.size;
}

/** Align network baseline with a client-authoritative ornate export (e.g. post-save). */
export function recordBlueprintNetworkShapeCountsFromOrnate(
  blueprintExternalId: string,
  ornateShapes: OrnateExport | undefined
): void {
  const shapes = ornateShapes as OrnateShapeLike[] | undefined;
  recordBlueprintNetworkShapeCounts(blueprintExternalId, {
    tsCount: countCanvasTsInOrnate(shapes),
    flatShapeCount: countFlatOrnateShapes(shapes),
  });
}

export function recordBlueprintNetworkShapeCounts(
  blueprintExternalId: string,
  counts: { tsCount: number; flatShapeCount: number }
): void {
  latestNetworkTsCountByBlueprintId.set(blueprintExternalId, counts.tsCount);
  latestNetworkFlatShapeCountByBlueprintId.set(blueprintExternalId, counts.flatShapeCount);
}

/** @deprecated Use recordBlueprintNetworkShapeCounts */
export function recordBlueprintNetworkTsCount(blueprintExternalId: string, tsCount: number): void {
  recordBlueprintNetworkShapeCounts(blueprintExternalId, {
    tsCount,
    flatShapeCount: latestNetworkFlatShapeCountByBlueprintId.get(blueprintExternalId) ?? 0,
  });
}

export function latestBlueprintNetworkTsCount(blueprintExternalId: string): number | undefined {
  return latestNetworkTsCountByBlueprintId.get(blueprintExternalId);
}

export function latestBlueprintNetworkFlatShapeCount(
  blueprintExternalId: string
): number | undefined {
  return latestNetworkFlatShapeCountByBlueprintId.get(blueprintExternalId);
}

export function clearBlueprintNetworkFetchMeta(blueprintExternalId: string): void {
  latestNetworkTsCountByBlueprintId.delete(blueprintExternalId);
  latestNetworkFlatShapeCountByBlueprintId.delete(blueprintExternalId);
}

/** @deprecated Use clearBlueprintNetworkFetchMeta */
export function clearBlueprintNetworkTsCount(blueprintExternalId: string): void {
  clearBlueprintNetworkFetchMeta(blueprintExternalId);
}
