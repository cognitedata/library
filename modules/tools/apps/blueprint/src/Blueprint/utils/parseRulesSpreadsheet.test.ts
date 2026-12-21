import {
  buildColumnMap,
  detectSchema,
  listRulesSpreadsheetSheetNames,
  parseRulesSpreadsheet,
} from "@/Blueprint/utils/parseRulesSpreadsheet";
import { Workbook } from "exceljs";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getRulesImportSheetNames: () => ["Rules"],
}));

async function buildRulesFile(rows: unknown[][], sheetName = "Rules"): Promise<File> {
  const workbook = new Workbook();
  const sheet = workbook.addWorksheet(sheetName);
  rows.forEach((row, rowIndex) => {
    sheet.getRow(rowIndex + 1).values = [undefined, ...row.map((cell) => String(cell ?? ""))];
  });
  const buffer = await workbook.xlsx.writeBuffer();
  return new File([buffer], "rules.xlsx", {
    type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  });
}

const RANGE_HEADERS = [
  "Rule ID",
  "Description",
  "Equipment Tag",
  "Component",
  "Tag to Measure",
  "Min Value",
  "Max Value",
  "Units",
  "Reason",
  "Reference",
];

describe("parseRulesSpreadsheet", () => {
  it("detects range schema and maps columns", () => {
    const schema = detectSchema(RANGE_HEADERS);
    expect(schema).toBe("range-schema");
    const { colMap, missing } = buildColumnMap(RANGE_HEADERS, schema);
    expect(missing).toEqual([]);
    expect(colMap.minValue).toBe(5);
  });

  it("lists sheet names and parses a range rules spreadsheet", async () => {
    const file = await buildRulesFile([
      [],
      [],
      RANGE_HEADERS,
      ["R1", "Pressure check", "P-101", "Pump", "TS_PRESS", "10", "100", "bar", "Safety", "Doc1"],
    ]);
    expect(await listRulesSpreadsheetSheetNames(file)).toEqual(["Rules"]);
    const parsed = await parseRulesSpreadsheet(file);
    expect(parsed.rows).toHaveLength(1);
    expect(parsed.rows[0]).toMatchObject({
      ruleId: "R1",
      tagToMeasure: ["TS_PRESS"],
      minValue: 10,
      maxValue: 100,
    });
  });
});
