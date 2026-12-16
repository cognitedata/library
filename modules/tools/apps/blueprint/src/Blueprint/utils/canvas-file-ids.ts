import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";

/** Collect file externalIds from FILE_URL shapes on the canvas. */
export function collectCanvasFileExternalIds(source: OrnateShapeObject[] | undefined): Set<string> {
  const ids = new Set<string>();
  for (const n of flattenOrnateExport(source)) {
    if (n.attrs?.type !== "FILE_URL") continue;
    const ext = n.attrs?.fileReference?.externalId;
    if (ext != null && String(ext).trim() !== "") {
      ids.add(String(ext).trim());
    }
  }
  return ids;
}
