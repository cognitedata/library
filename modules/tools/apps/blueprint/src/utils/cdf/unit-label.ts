import { repairMisdecodedUtf8 } from "@/utils/text/repair-utf8";

/** Units catalog symbols by unit externalId (e.g. `pressure:psi` -> `psi`). */
export type UnitCatalog = ReadonlyMap<string, string>;

export const EMPTY_UNIT_CATALOG: UnitCatalog = new Map();

export type UnitLabelInput = {
  /** Reference into the Units catalog. */
  unitExternalId?: unknown;
  /** Source unit text of the time series. */
  unit?: unknown;
  /** Label saved on the shape (`coreTimeseriesUnit`). */
  savedUnit?: unknown;
};

const nonEmptyText = (value: unknown): string | undefined => {
  if (typeof value !== "string") return undefined;
  // Repair before trimming: a misread no-break space (`Â` + U+00A0) is part of the text to repair.
  const trimmed = repairMisdecodedUtf8(value).trim();
  return trimmed || undefined;
};

/** Source unit texts that mean "no unit" (some projects store `no value` on thousands of time series). */
const PLACEHOLDER_UNITS = new Set(["no value", "unknown", "none", "n/a", "?"]);

const unitText = (value: unknown): string | undefined => {
  const text = nonEmptyText(value);
  return text && !PLACEHOLDER_UNITS.has(text.toLowerCase()) ? text : undefined;
};

/**
 * The unit text shown next to a time series value: the catalog symbol of `unitExternalId`, else
 * the source `unit` text, else the label saved on the shape. Anything that is not text is ignored.
 * Text that was misdecoded upstream (`Â°F`) is repaired, and placeholders (`no value`) count as
 * no unit.
 */
export function resolveUnitLabel(
  { unitExternalId, unit, savedUnit }: UnitLabelInput,
  catalog: UnitCatalog = EMPTY_UNIT_CATALOG
): string | undefined {
  const externalId = nonEmptyText(unitExternalId);
  const symbol = externalId ? unitText(catalog.get(externalId)) : undefined;
  return symbol ?? unitText(unit) ?? unitText(savedUnit);
}

/** Unit fields of a time series as the app holds them (DMS instance or legacy `Timeseries`). */
export type TimeSeriesUnitSource = {
  /** Source unit text (legacy) or the direct relation to a Units catalog node (DMS). */
  unit?: unknown;
  unitExternalId?: unknown;
  /** Source unit text of a DMS CogniteTimeSeries. */
  sourceUnit?: unknown;
  metadata?: unknown;
};

/** External id of a direct relation value (`{ space, externalId }`). */
function relationExternalId(value: unknown): string | undefined {
  if (!value || typeof value !== "object") return undefined;
  return nonEmptyText((value as Record<string, unknown>).externalId);
}

/** Catalog reference and source text of a time series' own unit fields. */
export function timeSeriesUnitInput(
  ts: TimeSeriesUnitSource | null | undefined
): Pick<UnitLabelInput, "unitExternalId" | "unit"> {
  if (!ts) return {};
  const metadata = ts.metadata;
  const metadataUnitExternalId =
    metadata && typeof metadata === "object"
      ? (metadata as Record<string, unknown>).unitExternalId
      : undefined;
  return {
    unitExternalId:
      nonEmptyText(ts.unitExternalId) ??
      nonEmptyText(metadataUnitExternalId) ??
      relationExternalId(ts.unit),
    unit: nonEmptyText(ts.unit) ?? ts.sourceUnit,
  };
}

/** `resolveUnitLabel` for a time series object; legacy copies keep `unitExternalId` in `metadata`. */
/**
 * The unit of a reading, the same way everywhere a latest value is shown (chip, cards, Atlas):
 * the reading's own unit fields, then the series', then the unit saved on the shape.
 */
export function readingUnitLabel(
  reading: { unit?: string; unitExternalId?: string } | null | undefined,
  ts: TimeSeriesUnitSource | null | undefined,
  catalog: UnitCatalog = EMPTY_UNIT_CATALOG,
  savedUnit?: unknown
): string | undefined {
  const own = timeSeriesUnitInput(ts);
  return resolveUnitLabel(
    {
      unitExternalId: reading?.unitExternalId ?? own.unitExternalId,
      unit: reading?.unit ?? own.unit,
      savedUnit,
    },
    catalog
  );
}

export function resolveTimeSeriesUnitLabel(
  ts: TimeSeriesUnitSource | null | undefined,
  catalog: UnitCatalog = EMPTY_UNIT_CATALOG,
  savedUnit?: unknown
): string | undefined {
  return resolveUnitLabel({ ...timeSeriesUnitInput(ts), savedUnit }, catalog);
}
