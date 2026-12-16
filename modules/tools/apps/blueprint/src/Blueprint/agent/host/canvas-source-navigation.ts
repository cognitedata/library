import type { OrnateShapeObject } from "@/ornate/ornate";

export function timeseriesExternalIdsMatch(
  shapeExt: string,
  candidateExt: string | undefined
): boolean {
  if (!candidateExt || shapeExt.length === 0) return false;
  if (shapeExt === candidateExt) return true;
  const shapeBare = shapeExt.includes("/") ? (shapeExt.split("/").pop() ?? shapeExt) : shapeExt;
  const candidateBare = candidateExt.includes("/")
    ? (candidateExt.split("/").pop() ?? candidateExt)
    : candidateExt;
  return shapeBare === candidateBare;
}

/** Resolve a Konva shape id from live ornate export for canvas navigation. */
export function findCanvasShapeIdForExternalId(
  flatShapes: OrnateShapeObject[],
  externalId: string,
  mode: "asset" | "timeseries" | "any"
): string | undefined {
  const target = externalId.trim();
  if (!target) return undefined;

  const shape = flatShapes.find((s) => {
    if (s.attrs?.type === "FILE_URL") return false;
    const assetExt = String(s.attrs?.coreAssetExternalId ?? "");
    const tsExt = String(s.attrs?.coreTimeseriesExternalId ?? "");
    if (mode === "asset" || mode === "any") {
      if (assetExt === target) return true;
    }
    if (mode === "timeseries" || mode === "any") {
      if (tsExt === target || timeseriesExternalIdsMatch(tsExt, target)) return true;
    }
    return false;
  });

  const id = shape?.attrs?.id;
  return id != null ? String(id) : undefined;
}
