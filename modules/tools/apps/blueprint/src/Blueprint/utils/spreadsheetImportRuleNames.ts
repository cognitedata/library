import type { RulesRow } from "@/Blueprint/utils/parseRulesSpreadsheet";

export type SpreadsheetImportRuleNames = {
  breachName: string;
  withinName: string;
};

export type SpreadsheetImportThresholdDisplay = {
  typeLabel: string;
  min: string;
  max: string;
  range: string;
};

const EMPTY_CELL = "—";

function formatThresholdNumber(value: number | undefined): string {
  return value === undefined ? EMPTY_CELL : String(value);
}

/** Display min/max/range values for spreadsheet import preview tables. */
export function formatSpreadsheetImportThreshold(
  row: Pick<RulesRow, "rowType" | "value" | "minValue" | "maxValue">
): SpreadsheetImportThresholdDisplay {
  const minVal = row.minValue ?? (row.rowType === "min" ? row.value : undefined);
  const maxVal = row.maxValue ?? (row.rowType === "max" ? row.value : undefined);

  const typeLabel = row.rowType === "range" ? "Range" : row.rowType === "min" ? "Min" : "Max";

  const range =
    row.rowType === "range" && minVal !== undefined && maxVal !== undefined
      ? `[${minVal} – ${maxVal}]`
      : EMPTY_CELL;

  return {
    typeLabel,
    min: formatThresholdNumber(minVal),
    max: formatThresholdNumber(maxVal),
    range,
  };
}

/** Human-readable rule names for spreadsheet-imported threshold pairs. */
export function spreadsheetImportRuleNames(
  rowType: RulesRow["rowType"]
): SpreadsheetImportRuleNames {
  switch (rowType) {
    case "range":
      return { breachName: "Exceedance", withinName: "Within range" };
    case "min":
      return { breachName: "Below min", withinName: "At or above min" };
    case "max":
      return { breachName: "Above max", withinName: "At or below max" };
  }
}
