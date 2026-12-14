import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";

/**
 * Collect TS externalIds from an ornate export tree (live canvas or Recoil snapshot), including
 * shapes the user linked to a time series. Save and load guards compare these counts, so they
 * stay inclusive; "what chips are on the blueprint" is `collectCanvasTsChipExternalIds`.
 */
export function collectCanvasTsExternalIds(source: OrnateShapeObject[] | undefined): Set<string> {
  const ids = new Set<string>();
  for (const n of flattenOrnateExport(source)) {
    const ext = n.attrs?.coreTimeseriesExternalId;
    if (ext != null && String(ext).trim() !== "") {
      ids.add(String(ext).trim());
    }
  }
  return ids;
}

/** Time series externalIds that have a chip on the blueprint (linked shapes are not chips). */
export function collectCanvasTsChipExternalIds(
  source: OrnateShapeObject[] | undefined
): Set<string> {
  const ids = new Set<string>();
  for (const n of flattenOrnateExport(source)) {
    if (!isTimeSeriesChip(n.attrs)) continue;
    const ext = n.attrs?.coreTimeseriesExternalId;
    if (ext != null && String(ext).trim() !== "") ids.add(String(ext).trim());
  }
  return ids;
}

/** Display tags (name + externalId) of the time series chips on the blueprint, for matching. */
export function collectCanvasTsTags(source: OrnateShapeObject[] | undefined): Set<string> {
  const tags = new Set<string>();
  for (const n of flattenOrnateExport(source)) {
    if (!isTimeSeriesChip(n.attrs)) continue;
    const name = n.attrs?.coreTimeseriesName;
    if (name != null && String(name).trim() !== "") {
      tags.add(String(name).trim());
    }
    const ext = n.attrs?.coreTimeseriesExternalId;
    if (ext != null && String(ext).trim() !== "") {
      tags.add(String(ext).trim());
    }
  }
  return tags;
}

export function normalizeTsExternalId(externalId: string | undefined | null): string {
  return externalId != null ? String(externalId).trim() : "";
}
