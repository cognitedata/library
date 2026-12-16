import type { CanvasShapeInstance } from "@/utils/cdf/blueprint-types";

/** Tier 1 promoted CanvasShape columns (Phase 1 filter fields). */
export type CanvasShapeTier1FilterColumns = {
  coreAssetExternalId?: string;
  coreTimeseriesExternalId?: string;
  attrsName?: string;
};

/** Konva attrs keys stripped from shapeConfig when persisted to dedicated columns. */
export const TIER1_STRIPPED_ATTR_KEYS = [
  "coreAssetExternalId",
  "coreTimeseriesExternalId",
  "name",
] as const;

export function trimOptionalText(value: unknown): string | undefined {
  if (value == null) return undefined;
  const s = String(value).trim();
  return s.length > 0 ? s : undefined;
}

/** Read Tier 1 values from in-memory ornate attrs (save path). */
export function tier1ColumnsFromAttrs(
  attrs: Record<string, unknown> | undefined
): CanvasShapeTier1FilterColumns {
  if (!attrs) return {};
  return {
    coreAssetExternalId: trimOptionalText(attrs.coreAssetExternalId),
    coreTimeseriesExternalId: trimOptionalText(attrs.coreTimeseriesExternalId),
    attrsName: trimOptionalText(attrs.name),
  };
}

function tier1FromShapeConfig(
  shapeConfig: Record<string, unknown> | undefined
): CanvasShapeTier1FilterColumns {
  if (!shapeConfig) return {};
  const cfgAttrs =
    shapeConfig.attrs && typeof shapeConfig.attrs === "object"
      ? (shapeConfig.attrs as Record<string, unknown>)
      : {};
  const cfgRoot = shapeConfig as Record<string, unknown>;
  return {
    coreAssetExternalId:
      trimOptionalText(cfgAttrs.coreAssetExternalId) ??
      trimOptionalText(cfgRoot.coreAssetExternalId),
    coreTimeseriesExternalId:
      trimOptionalText(cfgAttrs.coreTimeseriesExternalId) ??
      trimOptionalText(cfgRoot.coreTimeseriesExternalId),
    attrsName: trimOptionalText(cfgAttrs.name),
  };
}

/**
 * Resolve Tier 1 columns for backfill or merge: dedicated columns win, then shapeConfig.attrs.
 */
export function resolveTier1FilterColumns(shape: {
  coreAssetExternalId?: unknown;
  coreTimeseriesExternalId?: unknown;
  attrsName?: unknown;
  shapeConfig?: Record<string, unknown>;
}): CanvasShapeTier1FilterColumns {
  const fromConfig = tier1FromShapeConfig(shape.shapeConfig);
  return {
    coreAssetExternalId:
      trimOptionalText(shape.coreAssetExternalId) ?? fromConfig.coreAssetExternalId,
    coreTimeseriesExternalId:
      trimOptionalText(shape.coreTimeseriesExternalId) ?? fromConfig.coreTimeseriesExternalId,
    attrsName: trimOptionalText(shape.attrsName) ?? fromConfig.attrsName,
  };
}

/** Properties map for DMS upsert (omits undefined keys). */
export function tier1PropertiesForUpsert(
  columns: CanvasShapeTier1FilterColumns
): Record<string, string | null> {
  const out: Record<string, string | null> = {};
  if (columns.coreAssetExternalId !== undefined) {
    out.coreAssetExternalId = columns.coreAssetExternalId;
  } else {
    out.coreAssetExternalId = null;
  }
  if (columns.coreTimeseriesExternalId !== undefined) {
    out.coreTimeseriesExternalId = columns.coreTimeseriesExternalId;
  } else {
    out.coreTimeseriesExternalId = null;
  }
  if (columns.attrsName !== undefined) {
    out.attrsName = columns.attrsName;
  } else {
    out.attrsName = null;
  }
  return out;
}

export function tier1NeedsBackfill(
  shape: CanvasShapeInstance,
  resolved: CanvasShapeTier1FilterColumns
): boolean {
  const hasResolved =
    Boolean(resolved.coreAssetExternalId) ||
    Boolean(resolved.coreTimeseriesExternalId) ||
    Boolean(resolved.attrsName);
  if (!hasResolved) return false;
  const colAsset = trimOptionalText(shape.coreAssetExternalId);
  const colTs = trimOptionalText(shape.coreTimeseriesExternalId);
  const colName = trimOptionalText(shape.attrsName);
  return (
    colAsset !== resolved.coreAssetExternalId ||
    colTs !== resolved.coreTimeseriesExternalId ||
    colName !== resolved.attrsName
  );
}

/** Merge Tier 1 columns into ornate attrs for canvas load (column precedence). */
export function mergeTier1IntoOrnateAttrs<T extends Record<string, unknown>>(
  attrs: T,
  shape: Pick<
    CanvasShapeInstance,
    "coreAssetExternalId" | "coreTimeseriesExternalId" | "attrsName" | "shapeConfig"
  >
): T {
  const resolved = resolveTier1FilterColumns(shape);
  const next: Record<string, unknown> = { ...attrs };
  if (resolved.coreAssetExternalId !== undefined) {
    next.coreAssetExternalId = resolved.coreAssetExternalId;
  }
  if (resolved.coreTimeseriesExternalId !== undefined) {
    next.coreTimeseriesExternalId = resolved.coreTimeseriesExternalId;
  }
  if (resolved.attrsName !== undefined) {
    next.name = resolved.attrsName;
  }
  return next as T;
}

export function shapeHasTimeseriesLink(
  shape: Pick<CanvasShapeInstance, "coreTimeseriesExternalId" | "shapeConfig">
): boolean {
  return Boolean(resolveTier1FilterColumns(shape).coreTimeseriesExternalId);
}
