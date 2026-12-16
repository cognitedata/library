import { getRulesImportSheetNames } from "@/config/customerSettings";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import type { CellValue, Workbook, Worksheet } from "exceljs";

async function loadWorkbook(buffer: ArrayBuffer): Promise<Workbook> {
  const { Workbook: WorkbookCtor } = await import("exceljs");
  const workbook = new WorkbookCtor();
  await workbook.xlsx.load(buffer);
  return workbook;
}

function normalizeCellValue(value: CellValue): unknown {
  if (value === null || value === undefined) return "";
  if (typeof value === "object") {
    if (value instanceof Date) return value;
    if ("formula" in value) {
      const result = value.result;
      return result === null || result === undefined ? "" : normalizeCellValue(result as CellValue);
    }
    if ("richText" in value) {
      return value.richText.map((part) => part.text).join("");
    }
    if ("text" in value) {
      return value.text;
    }
    return String(value);
  }
  return value;
}

/** Mirror xlsx `sheet_to_json(..., { header: 1, defval: "" })` for header/data scanning. */
function worksheetToRows(worksheet: Worksheet): unknown[][] {
  const rows: unknown[][] = [];
  const rowCount = worksheet.rowCount;
  const colCount = worksheet.columnCount;

  for (let rowIndex = 1; rowIndex <= rowCount; rowIndex++) {
    const row = worksheet.getRow(rowIndex);
    const lastCol = Math.max(colCount, row.actualCellCount);
    const cells: unknown[] = [];
    for (let colIndex = 1; colIndex <= lastCol; colIndex++) {
      cells.push(normalizeCellValue(row.getCell(colIndex).value));
    }
    rows.push(cells);
  }

  return rows;
}

export type RulesImportSchema = "legacy-schema" | "range-schema";

export type RulesRow = {
  ruleId: string;
  description: string;
  equipmentTag: string; // asset externalId / equipment tag
  component: string; // specific part of the asset being monitored
  /** One or more historian tag names — a single cell may contain multiple tags, one per line */
  tagToMeasure: string[];
  /** Legacy single-threshold column */
  value?: number;
  units: string;
  /** Legacy Min/Max direction column */
  minOrMax?: "Min" | "Max";
  minValue?: number;
  maxValue?: number;
  rowType: "min" | "max" | "range";
  reason: string;
  reference: string;
};

export type MatchedRow = RulesRow & {
  /** The single tag this entry was resolved for (one MatchedRow produced per tag in tagToMeasure) */
  singleTag: string;
  /** The resolved CogniteTimeSeries, or null if no match found */
  matchedTs: CogniteTimeSeriesInstance | null;
  /** True when more than one TS matched the same tag */
  matchAmbiguous: boolean;
  /** All candidate matches when ambiguous */
  matchedTsCandidates: CogniteTimeSeriesInstance[];
};

export type ParsedRulesSpreadsheet = {
  rows: RulesRow[];
  /** Rows keyed by timeseries tag (`tagToMeasure`) */
  byCogniteTimeSeriesInstance: Map<string, RulesRow[]>;
  /** Rows keyed by asset externalId (`equipmentTag`) */
  byAsset: Map<string, RulesRow[]>;
  warnings: string[];
  schema: RulesImportSchema;
};

export type RulesSpreadsheetValidation = {
  ok: boolean;
  warnings: string[];
  schema?: RulesImportSchema;
};

type RulesSpreadsheetColumnKey = Exclude<keyof RulesRow, "rowType">;

/** Column header aliases — case-insensitive, whitespace-normalised */
const COLUMN_ALIASES: Record<RulesSpreadsheetColumnKey, string[]> = {
  ruleId: ["rrp id", "rrpid", "rrp", "rule id", "rule_id", "rule group name", "rule_group_name"],
  description: ["description", "desc", "rule description", "rule_description"],
  equipmentTag: ["equipment tag", "equipmenttag", "asset", "asset tag", "equipment_tag"],
  component: [
    "component or equipment description",
    "componentorequipmentdescription",
    "component",
    "component description",
  ],
  tagToMeasure: [
    "tag to measure",
    "tagtomeasure",
    "timeseries external id",
    "timeseries id",
    "timeseries",
    "time series",
    "ts external id",
    "ts id",
    "ts_id",
    "ts name",
    "ts_name",
    "external id",
    "external_id",
    "cognite external id",
  ],
  value: ["value", "threshold"],
  units: ["units", "unit"],
  minOrMax: ["min or max", "minormax", "min/max"],
  minValue: [
    "min value",
    "minvalue",
    "min_value",
    "minimum",
    "min",
    "low value",
    "lower limit",
    "low limit",
  ],
  maxValue: [
    "max value",
    "maxvalue",
    "max_value",
    "maximum",
    "max",
    "high value",
    "upper limit",
    "high limit",
  ],
  reason: ["reason", "cause", "basis"],
  reference: ["reference", "ref", "document reference"],
};

/** Optional columns in every schema — missing is not an error */
const BASE_OPTIONAL_COLUMNS: Set<RulesSpreadsheetColumnKey> = new Set([
  "reason",
  "reference",
  "units",
  "component",
]);

const MAX_HEADER_SCAN_ROWS = 30;

function normalise(s: unknown): string {
  return String(s ?? "")
    .replace(/^\uFEFF/, "")
    .toLowerCase()
    .replace(/\([^)]*\)/g, " ")
    .replace(/[[\]]/g, " ")
    .replace(/[_\s]+/g, " ")
    .trim();
}

/** Short aliases must match the whole header so "Min or Max" is not read as min threshold. */
const EXACT_ONLY_HEADER_ALIASES = new Set(["min", "max"]);

function headerMatchesAlias(normalisedHeader: string, alias: string): boolean {
  if (!normalisedHeader || !alias) return false;
  if (normalisedHeader === alias) return true;
  if (EXACT_ONLY_HEADER_ALIASES.has(alias)) return false;
  return normalisedHeader.startsWith(`${alias} `) || normalisedHeader.startsWith(`${alias}(`);
}

/** Split a multi-tag cell on newlines, semicolons, commas, or hyphens; trim each token. */
function splitTags(raw: string): string[] {
  return raw
    .split(/[\n\r;,\-]+/)
    .map((t) => t.trim())
    .filter((t) => t.length > 0);
}

function findCol(headers: string[], aliases: string[]): number {
  const sorted = [...aliases].sort((a, b) => b.length - a.length);
  return headers.findIndex((h) => {
    const n = normalise(h);
    return sorted.some((alias) => headerMatchesAlias(n, alias));
  });
}

/** Prefer range-schema when min/max threshold columns are present (rules sheet or export layout). */
export function detectSchema(headers: string[]): RulesImportSchema {
  const hasMinValueCol = findCol(headers, COLUMN_ALIASES.minValue) >= 0;
  const hasMaxValueCol = findCol(headers, COLUMN_ALIASES.maxValue) >= 0;
  const hasExportRangeCols =
    findCol(headers, ["exceedance value", "exceedance_value"]) >= 0 ||
    findCol(headers, ["within range value", "within_range_value"]) >= 0;
  return hasMinValueCol || hasMaxValueCol || hasExportRangeCols ? "range-schema" : "legacy-schema";
}

export function buildColumnMap(
  headers: string[],
  schema: RulesImportSchema
): {
  colMap: Record<RulesSpreadsheetColumnKey, number>;
  missing: RulesSpreadsheetColumnKey[];
} {
  const optional = new Set(BASE_OPTIONAL_COLUMNS);
  if (schema === "range-schema") {
    optional.add("value");
    optional.add("minOrMax");
    optional.add("minValue");
    optional.add("maxValue");
    optional.add("ruleId");
    optional.add("description");
    optional.add("equipmentTag");
  } else {
    optional.add("minValue");
    optional.add("maxValue");
  }

  const colMap = Object.fromEntries(
    (Object.keys(COLUMN_ALIASES) as RulesSpreadsheetColumnKey[]).map((key) => [
      key,
      findCol(headers, COLUMN_ALIASES[key]),
    ])
  ) as Record<RulesSpreadsheetColumnKey, number>;

  const missing = (Object.keys(colMap) as RulesSpreadsheetColumnKey[]).filter(
    (k) => colMap[k] === -1 && !optional.has(k)
  );

  if (schema === "range-schema") {
    const hasMinValueCol = colMap.minValue >= 0;
    const hasMaxValueCol = colMap.maxValue >= 0;
    if (!hasMinValueCol && !hasMaxValueCol) {
      missing.push("minValue");
    }
    if (colMap.tagToMeasure < 0) {
      missing.push("tagToMeasure");
    }
  }

  return { colMap, missing };
}

type ResolvedSheetLayout = {
  headers: string[];
  dataRows: unknown[][];
  schema: RulesImportSchema;
};

function formatMissingColumns(missing: RulesSpreadsheetColumnKey[]): string {
  const labels: Record<RulesSpreadsheetColumnKey, string> = {
    ruleId: "rule_group_name / rule id",
    description: "description",
    equipmentTag: "equipment tag",
    component: "component",
    tagToMeasure: "ts_id / tag to measure",
    value: "value",
    units: "unit",
    minOrMax: "min or max",
    minValue: "min_value",
    maxValue: "max_value",
    reason: "reason",
    reference: "reference",
  };
  return missing.map((k) => labels[k] ?? k).join(", ");
}

/** Find header row — a titled rules sheet (row 3), export (row 1), or title rows above headers. */
function resolveSheetLayout(sheet: Worksheet, warnings: string[]): ResolvedSheetLayout | null {
  const all: unknown[][] = worksheetToRows(sheet);
  if (all.length === 0) {
    warnings.push("Spreadsheet appears to be empty.");
    return null;
  }

  const scanThrough = Math.min(all.length, MAX_HEADER_SCAN_ROWS);
  let bestAttempt: {
    rowIndex: number;
    headers: string[];
    schema: RulesImportSchema;
    missing: RulesSpreadsheetColumnKey[];
  } | null = null;

  for (let idx = 0; idx < scanThrough; idx++) {
    const headers = (all[idx] as unknown[]).map((h) => String(h ?? ""));
    if (headers.every((h) => !normalise(h))) continue;
    const schema = detectSchema(headers);
    const { missing } = buildColumnMap(headers, schema);
    if (missing.length === 0) {
      return { headers, dataRows: all.slice(idx + 1), schema };
    }
    const missingWeight = missing.length;
    if (
      !bestAttempt ||
      missingWeight < bestAttempt.missing.length ||
      (missingWeight === bestAttempt.missing.length && idx < bestAttempt.rowIndex)
    ) {
      bestAttempt = { rowIndex: idx, headers, schema, missing };
    }
  }

  if (bestAttempt) {
    const headerPreview = bestAttempt.headers
      .map((h) => String(h ?? "").trim())
      .filter((h) => h.length > 0)
      .slice(0, 14)
      .join(", ");
    warnings.push(
      `Could not find a valid header row (closest match was row ${bestAttempt.rowIndex + 1}, ${bestAttempt.schema}). Missing: ${formatMissingColumns(bestAttempt.missing)}. Headers seen: ${headerPreview || "(none)"}. Export layout needs ts_id (or ts_name) plus min_value and/or max_value.`
    );
  } else {
    warnings.push(
      "Could not find a header row with required import columns. Check header names (e.g. ts_id, min_value, max_value for the export layout)."
    );
  }
  return null;
}

function parseOptionalFloat(raw: string): number | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  const n = Number.parseFloat(trimmed);
  return Number.isNaN(n) ? undefined : n;
}

function parseLegacyRow(
  r: unknown[],
  colMap: Record<RulesSpreadsheetColumnKey, number>,
  rowIndex: number,
  warnings: string[]
): RulesRow | null {
  const get = (key: RulesSpreadsheetColumnKey) =>
    colMap[key] >= 0 ? String(r[colMap[key]] ?? "").trim() : "";

  const tagToMeasure = splitTags(get("tagToMeasure"));
  const equipmentTag = get("equipmentTag");
  if (tagToMeasure.length === 0 && !equipmentTag) return null;

  const rawValue = get("value");
  const value = Number.parseFloat(rawValue);
  if (Number.isNaN(value)) {
    warnings.push(`Row ${rowIndex + 1}: could not parse numeric value "${rawValue}" — skipped.`);
    return null;
  }

  const rawMinMax = get("minOrMax");
  const minOrMax: "Min" | "Max" = normalise(rawMinMax) === "min" ? "Min" : "Max";
  const rowType = minOrMax === "Min" ? "min" : "max";

  const rawRuleId = colMap.ruleId >= 0 ? r[colMap.ruleId] : "";
  const ruleId = String(rawRuleId ?? "").trim();

  return {
    ruleId,
    description: get("description"),
    equipmentTag,
    component: get("component"),
    tagToMeasure,
    value,
    units: get("units"),
    minOrMax,
    minValue: rowType === "min" ? value : undefined,
    maxValue: rowType === "max" ? value : undefined,
    rowType,
    reason: get("reason"),
    reference: get("reference"),
  };
}

function parseRangeRow(
  r: unknown[],
  colMap: Record<RulesSpreadsheetColumnKey, number>,
  rowIndex: number,
  warnings: string[]
): RulesRow | null {
  const get = (key: RulesSpreadsheetColumnKey) =>
    colMap[key] >= 0 ? String(r[colMap[key]] ?? "").trim() : "";

  const tagToMeasure = splitTags(get("tagToMeasure"));
  const equipmentTag = get("equipmentTag");
  if (tagToMeasure.length === 0) return null;

  const minValue = parseOptionalFloat(get("minValue"));
  const maxValue = parseOptionalFloat(get("maxValue"));

  if (minValue === undefined && maxValue === undefined) {
    warnings.push(`Row ${rowIndex + 1}: no Min Value or Max Value — skipped.`);
    return null;
  }

  const rawMinCell = get("minValue");
  if (rawMinCell && minValue === undefined) {
    warnings.push(`Row ${rowIndex + 1}: could not parse Min Value "${rawMinCell}" — skipped.`);
    return null;
  }
  const rawMaxCell = get("maxValue");
  if (rawMaxCell && maxValue === undefined) {
    warnings.push(`Row ${rowIndex + 1}: could not parse Max Value "${rawMaxCell}" — skipped.`);
    return null;
  }

  let rowType: RulesRow["rowType"];
  if (minValue !== undefined && maxValue !== undefined) {
    rowType = "range";
  } else if (minValue !== undefined) {
    rowType = "min";
  } else {
    rowType = "max";
  }

  const rawRuleId = colMap.ruleId >= 0 ? r[colMap.ruleId] : "";
  const ruleId = String(rawRuleId ?? "").trim();

  return {
    ruleId,
    description: get("description"),
    equipmentTag,
    component: get("component"),
    tagToMeasure,
    units: get("units"),
    minValue,
    maxValue,
    rowType,
    reason: get("reason"),
    reference: get("reference"),
  };
}

/** The first sheet name that matches a preferred name (case-insensitive), in preference order. */
function findPreferredSheetName(
  sheetNames: readonly string[],
  preferred: readonly string[]
): string | undefined {
  for (const name of preferred) {
    const wanted = name.trim().toUpperCase();
    const match = sheetNames.find((n) => n.trim().toUpperCase() === wanted);
    if (match) return match;
  }
  return undefined;
}

/**
 * Resolves which sheet to parse when no explicit `sheetName` is passed: the first sheet named in
 * `customerConfig.rulesImportSheetNames`, else the first sheet (with a warning when names are set).
 */
function resolveSheetLegacy(
  workbook: Workbook,
  warnings: string[],
  preferred: readonly string[] = getRulesImportSheetNames()
): Worksheet {
  const preferredName = findPreferredSheetName(
    workbook.worksheets.map((sheet) => sheet.name),
    preferred
  );
  const preferredSheet = workbook.worksheets.find((sheet) => sheet.name === preferredName);
  if (preferredSheet) {
    return preferredSheet;
  }
  const firstSheet = workbook.worksheets[0];
  if (preferred.length > 0) {
    const names = preferred.map((name) => `"${name}"`).join(" or ");
    warnings.push(
      `Sheet ${names} not found — falling back to first sheet "${firstSheet.name}". Verify this is the correct sheet.`
    );
  }
  return firstSheet;
}

/**
 * The sheet the import UI selects first: the first one named in
 * `customerConfig.rulesImportSheetNames` (case-insensitive), otherwise the first sheet.
 */
export function defaultRulesImportSheetName(
  sheetNames: string[],
  preferred: readonly string[] = getRulesImportSheetNames()
): string | undefined {
  if (sheetNames.length === 0) return undefined;
  return findPreferredSheetName(sheetNames, preferred) ?? sheetNames[0];
}

export async function listRulesSpreadsheetSheetNames(file: File): Promise<string[]> {
  const buffer = await file.arrayBuffer();
  const workbook = await loadWorkbook(buffer);
  return workbook.worksheets.map((sheet) => sheet.name);
}

/**
 * Returns true when the header row (row 3 per `range: 2`) includes all required rules-import columns.
 * On failure, appends the same style of messages the full parser uses.
 */
export function validateRulesImportSheet(
  sheet: Worksheet,
  warnings: string[]
): RulesSpreadsheetValidation {
  const layout = resolveSheetLayout(sheet, warnings);
  if (!layout) {
    return { ok: false, warnings };
  }
  return { ok: true, warnings, schema: layout.schema };
}

function resolveSheetExplicit(
  workbook: Workbook,
  sheetName: string,
  warnings: string[]
): Worksheet | null {
  const found =
    workbook.getWorksheet(sheetName) ??
    workbook.worksheets.find((sheet) => sheet.name.trim() === sheetName.trim());
  if (!found) {
    const sheetNames = workbook.worksheets.map((sheet) => sheet.name);
    warnings.push(`Sheet "${sheetName}" not found. Available: ${sheetNames.join(", ")}.`);
    return null;
  }
  return found;
}

/**
 * Read `file` and validate that `sheetName` exists and matches the rules-import column schema.
 * Use before loading timeseries / opening the import confirm modal.
 */
export async function validateRulesSpreadsheetSheet(
  file: File,
  sheetName: string
): Promise<RulesSpreadsheetValidation> {
  const buffer = await file.arrayBuffer();
  const workbook = await loadWorkbook(buffer);
  const warnings: string[] = [];
  const sheet = resolveSheetExplicit(workbook, sheetName, warnings);
  if (!sheet) {
    return { ok: false, warnings };
  }
  return validateRulesImportSheet(sheet, warnings);
}

export type ParseRulesSpreadsheetOptions = {
  /** When set, import this tab only; no preferred-sheet / first-sheet fallback. */
  sheetName?: string;
};

export async function parseRulesSpreadsheet(
  file: File,
  options?: ParseRulesSpreadsheetOptions
): Promise<ParsedRulesSpreadsheet> {
  const buffer = await file.arrayBuffer();
  const workbook = await loadWorkbook(buffer);

  const warnings: string[] = [];
  let sheet: Worksheet;
  if (options?.sheetName !== undefined) {
    const resolved = resolveSheetExplicit(workbook, options.sheetName, warnings);
    if (!resolved) {
      return {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings,
        schema: "legacy-schema",
      };
    }
    sheet = resolved;
  } else {
    sheet = resolveSheetLegacy(workbook, warnings);
  }

  const layout = resolveSheetLayout(sheet, warnings);
  if (!layout) {
    return {
      rows: [],
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings,
      schema: "legacy-schema",
    };
  }

  const { headers, dataRows, schema } = layout;

  if (dataRows.length === 0) {
    warnings.push("Spreadsheet has a valid header row but no data rows below it.");
  }

  const { colMap } = buildColumnMap(headers, schema);

  const rows: RulesRow[] = [];

  for (let i = 0; i < dataRows.length; i++) {
    const r = dataRows[i] as unknown[];
    const parsed =
      schema === "range-schema"
        ? parseRangeRow(r, colMap, i + 2, warnings)
        : parseLegacyRow(r, colMap, i + 2, warnings);
    if (parsed) rows.push(parsed);
  }

  const byCogniteTimeSeriesInstance = new Map<string, RulesRow[]>();
  const byAsset = new Map<string, RulesRow[]>();

  for (const row of rows) {
    for (const tag of row.tagToMeasure) {
      const existing = byCogniteTimeSeriesInstance.get(tag) ?? [];
      existing.push(row);
      byCogniteTimeSeriesInstance.set(tag, existing);
    }
    if (row.equipmentTag) {
      const existing = byAsset.get(row.equipmentTag) ?? [];
      existing.push(row);
      byAsset.set(row.equipmentTag, existing);
    }
  }

  return { rows, byCogniteTimeSeriesInstance, byAsset, warnings, schema };
}

/**
 * Expands each row by its tags and matches each tag to a CogniteTimeSeries.
 * A row with N tags produces N MatchedRow entries (one per tag).
 *
 * Both sides are normalised: lowercase + collapse whitespace.
 *
 * Match priority per tag:
 *   1. Exact:          normalise(ts.name) === normalise(tag)
 *   2. TS contains tag: normalise(ts.name).includes(normalise(tag))
 *   3. Tag contains TS: normalise(tag).includes(normalise(ts.name))
 *
 * When multiple TS satisfy the same priority level, `matchAmbiguous` is true
 * and all candidates are returned in `matchedTsCandidates`.
 */
export function matchCogniteTimeSeriesInstance(
  rows: RulesRow[],
  allCogniteTimeSeriesInstance: CogniteTimeSeriesInstance[]
): MatchedRow[] {
  const result: MatchedRow[] = [];

  for (const row of rows) {
    const tags = row.tagToMeasure.length > 0 ? row.tagToMeasure : [""];

    for (const singleTag of tags) {
      const needle = normalise(singleTag);

      if (!needle) {
        result.push({
          ...row,
          singleTag,
          matchedTs: null,
          matchAmbiguous: false,
          matchedTsCandidates: [],
        });
        continue;
      }

      // Priority 1: exact match on full TS name
      const exact = allCogniteTimeSeriesInstance.filter(
        (ts) => normalise(ts.name ?? "") === needle
      );
      if (exact.length > 0) {
        result.push({
          ...row,
          singleTag,
          matchedTs: exact[0],
          matchAmbiguous: exact.length > 1,
          matchedTsCandidates: exact,
        });
        continue;
      }

      // Priority 2: tag matches a COMPLETE dot-separated segment of the TS name.
      // e.g. tag "FNH4D410" correctly matches "SITE.L4.CO.FNH4D410" (last segment)
      // but NOT "SITE.L4.CO.FNH4D410N" (segment is "fnh4d410n", not "fnh4d410").
      const segmentMatch = allCogniteTimeSeriesInstance.filter((ts) =>
        normalise(ts.name ?? "")
          .split(".")
          .includes(needle)
      );
      if (segmentMatch.length > 0) {
        result.push({
          ...row,
          singleTag,
          matchedTs: segmentMatch[0],
          matchAmbiguous: segmentMatch.length > 1,
          matchedTsCandidates: segmentMatch,
        });
        continue;
      }

      // Priority 3: exact match on externalId (for views where name is not populated).
      const extIdExact = allCogniteTimeSeriesInstance.filter(
        (ts) => normalise(ts.externalId) === needle
      );
      if (extIdExact.length > 0) {
        result.push({
          ...row,
          singleTag,
          matchedTs: extIdExact[0],
          matchAmbiguous: extIdExact.length > 1,
          matchedTsCandidates: extIdExact,
        });
        continue;
      }

      // Priority 4: tag matches a dot-segment of externalId (e.g. externalId = 'SITE.L4.CO.FNH4D410').
      const extIdSegment = allCogniteTimeSeriesInstance.filter((ts) =>
        normalise(ts.externalId).split(".").includes(needle)
      );
      if (extIdSegment.length > 0) {
        result.push({
          ...row,
          singleTag,
          matchedTs: extIdSegment[0],
          matchAmbiguous: extIdSegment.length > 1,
          matchedTsCandidates: extIdSegment,
        });
        continue;
      }

      result.push({
        ...row,
        singleTag,
        matchedTs: null,
        matchAmbiguous: false,
        matchedTsCandidates: [],
      });
    }
  }

  return result;
}
