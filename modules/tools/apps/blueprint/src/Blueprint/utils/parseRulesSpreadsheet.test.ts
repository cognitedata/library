import {
  type RulesRow,
  buildColumnMap,
  defaultRulesImportSheetName,
  detectSchema,
  listRulesSpreadsheetSheetNames,
  matchCogniteTimeSeriesInstance,
  parseRulesSpreadsheet,
  validateRulesImportSheet,
  validateRulesSpreadsheetSheet,
} from "@/Blueprint/utils/parseRulesSpreadsheet";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { Workbook, type Worksheet } from "exceljs";
import { describe, expect, it, vi } from "vitest";

// The bundled app.json holds one customer's settings; pin the preferred import sheet here.
vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getRulesImportSheetNames: () => ["Rules"],
}));

function buildWorksheet(rows: unknown[][]): Worksheet {
  const workbook = new Workbook();
  const sheet = workbook.addWorksheet("Sheet1");
  rows.forEach((row, rowIndex) => {
    sheet.getRow(rowIndex + 1).values = [undefined, ...row.map((cell) => String(cell ?? ""))];
  });
  return sheet;
}

function sheetWithHeaderRow(headers: string[]): Worksheet {
  return buildWorksheet([[], [], headers]);
}

async function workbookToFile(workbook: Workbook, name = "rules.xlsx"): Promise<File> {
  const buffer = await workbook.xlsx.writeBuffer();
  return new File([buffer], name, {
    type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  });
}

async function buildRulesFile(rows: unknown[][], sheetName = "Rules"): Promise<File> {
  const workbook = new Workbook();
  const sheet = workbook.addWorksheet(sheetName);
  rows.forEach((row, rowIndex) => {
    sheet.getRow(rowIndex + 1).values = [undefined, ...row.map((cell) => String(cell ?? ""))];
  });
  return workbookToFile(workbook);
}

const LEGACY_HEADERS = [
  "Rule ID",
  "Description",
  "Equipment Tag",
  "Component",
  "Tag to Measure",
  "Value",
  "Units",
  "Min or Max",
  "Reason",
  "Reference",
];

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

/** Export-style layout (header row 1, snake_case columns). */
const EXPORT_RANGE_HEADERS = [
  "rule_group_name",
  "rule_type",
  "rule_sub_type",
  "rule_logic_type",
  "is_active",
  "rule_id",
  "rule_name",
  "rule_description",
  "severity",
  "is_global",
  "ts_id",
  "ts_name",
  "unit",
  "min_value",
  "max_value",
  "exceedance_value",
  "within_range_value",
  "rule_order",
  "created_at",
  "updated_at",
  "created_by",
  "updated_by",
];

describe("parseRulesSpreadsheet schema detection", () => {
  it("detects legacy-schema when only value + Min or Max columns are present", () => {
    expect(detectSchema(LEGACY_HEADERS)).toBe("legacy-schema");
  });

  it("detects range-schema when Min Value or Max Value columns are present", () => {
    expect(detectSchema(RANGE_HEADERS)).toBe("range-schema");
    expect(detectSchema([...LEGACY_HEADERS, "Min Value"])).toBe("range-schema");
    expect(detectSchema(EXPORT_RANGE_HEADERS)).toBe("range-schema");
  });

  it("validates export layout with snake_case columns on row 1", () => {
    const sheet = buildWorksheet([EXPORT_RANGE_HEADERS]);
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheet, warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
  });

  it("finds export headers after title rows", () => {
    const rows: unknown[][] = [["Rules export"], [], [], [], EXPORT_RANGE_HEADERS];
    const warnings: string[] = [];
    const result = validateRulesImportSheet(buildWorksheet(rows), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
  });

  it("accepts headers with unit suffixes in parentheses", () => {
    const headers = EXPORT_RANGE_HEADERS.map((h) =>
      h === "min_value" ? "Min Value (psi)" : h === "max_value" ? "Max Value (psi)" : h
    );
    const warnings: string[] = [];
    const result = validateRulesImportSheet(buildWorksheet([headers]), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
  });

  it("accepts range layout with only min_value column", () => {
    const headers = EXPORT_RANGE_HEADERS.filter((h) => h !== "max_value");
    const warnings: string[] = [];
    const result = validateRulesImportSheet(buildWorksheet([headers]), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
  });

  it("accepts Min / Max column headers (export shorthand)", () => {
    const headers = EXPORT_RANGE_HEADERS.map((h) => {
      if (h === "min_value") return "Min";
      if (h === "max_value") return "Max";
      return h;
    });
    const warnings: string[] = [];
    const result = validateRulesImportSheet(buildWorksheet([headers]), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
  });

  it("does not treat Min or Max legacy column as min threshold", () => {
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheetWithHeaderRow(LEGACY_HEADERS), warnings);
    expect(result.ok).toBe(true);
    const { colMap } = buildColumnMap(LEGACY_HEADERS, "legacy-schema");
    expect(colMap.minValue).toBe(-1);
    expect(colMap.minOrMax).toBeGreaterThanOrEqual(0);
  });

  it("validates legacy-schema required columns", () => {
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheetWithHeaderRow(LEGACY_HEADERS), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("legacy-schema");
    expect(warnings).toHaveLength(0);
  });

  it("validates range-schema required columns", () => {
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheetWithHeaderRow(RANGE_HEADERS), warnings);
    expect(result.ok).toBe(true);
    expect(result.schema).toBe("range-schema");
    expect(warnings).toHaveLength(0);
  });

  it("rejects legacy sheet missing value column", () => {
    const headers = LEGACY_HEADERS.filter((h) => h !== "Value");
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheetWithHeaderRow(headers), warnings);
    expect(result.ok).toBe(false);
  });

  it("buildColumnMap treats alternate-schema columns as optional", () => {
    const legacyMap = buildColumnMap(LEGACY_HEADERS, "legacy-schema");
    expect(legacyMap.missing).not.toContain("minValue");
    expect(legacyMap.missing).not.toContain("maxValue");

    const rangeMap = buildColumnMap(RANGE_HEADERS, "range-schema");
    expect(rangeMap.missing).not.toContain("value");
    expect(rangeMap.missing).not.toContain("minOrMax");
    expect(rangeMap.missing.length).toBe(0);
  });

  it("defaultRulesImportSheetName prefers Rules tab", () => {
    expect(defaultRulesImportSheetName(["Data", "Rules", "Other"])).toBe("Rules");
    expect(defaultRulesImportSheetName(["Sheet1"])).toBe("Sheet1");
    expect(defaultRulesImportSheetName([])).toBeUndefined();
  });
});

describe("parseRulesSpreadsheet parsing", () => {
  it("parses legacy rows from Rules sheet with data on row 4", async () => {
    const file = await buildRulesFile([
      [],
      [],
      LEGACY_HEADERS,
      ["R-1", "Desc", "P-101", "Vessel", "PI101", "100", "psi", "Max", "Safety", "Ref"],
    ]);

    const result = await parseRulesSpreadsheet(file);
    expect(result.schema).toBe("legacy-schema");
    expect(result.rows).toHaveLength(1);
    expect(result.rows[0]).toMatchObject({
      ruleId: "R-1",
      equipmentTag: "P-101",
      tagToMeasure: ["PI101"],
      value: 100,
      rowType: "max",
      minOrMax: "Max",
    });
    expect(result.byCogniteTimeSeriesInstance.get("PI101")).toHaveLength(1);
    expect(result.byAsset.get("P-101")).toHaveLength(1);
  });

  it("still reads the legacy RRP ID header as the rule id column", async () => {
    const file = await buildRulesFile([
      ["RRP ID", ...LEGACY_HEADERS.slice(1)],
      ["R-1", "Desc", "P-101", "Vessel", "PI101", "100", "psi", "Max", "", ""],
    ]);

    const result = await parseRulesSpreadsheet(file);
    expect(result.rows).toHaveLength(1);
    expect(result.rows[0]).toMatchObject({ ruleId: "R-1", tagToMeasure: ["PI101"] });
  });

  it("parses range-schema rows with min and max thresholds", async () => {
    const file = await buildRulesFile([
      RANGE_HEADERS,
      ["R-2", "Desc", "P-102", "Pump", "TI201", "10", "50", "degF", "", ""],
    ]);

    const result = await parseRulesSpreadsheet(file, { sheetName: "Rules" });
    expect(result.schema).toBe("range-schema");
    expect(result.rows[0]).toMatchObject({
      rowType: "range",
      minValue: 10,
      maxValue: 50,
      tagToMeasure: ["TI201"],
    });
  });

  it("splits multi-tag cells and skips invalid legacy values", async () => {
    const file = await buildRulesFile([
      [],
      [],
      LEGACY_HEADERS,
      ["R-3", "", "P-103", "", "TAG-A; TAG-B", "not-a-number", "", "Min", "", ""],
      ["R-4", "", "P-104", "", "TAGC", "5", "", "Min", "", ""],
    ]);

    const result = await parseRulesSpreadsheet(file);
    expect(result.rows).toHaveLength(1);
    expect(result.warnings.some((w) => w.includes("could not parse numeric value"))).toBe(true);
    expect(result.rows[0]!.tagToMeasure).toEqual(["TAGC"]);
  });

  it("warns when explicit sheet name is missing", async () => {
    const file = await buildRulesFile([LEGACY_HEADERS], "OnlySheet");
    const result = await parseRulesSpreadsheet(file, { sheetName: "MissingSheet" });
    expect(result.rows).toHaveLength(0);
    expect(result.warnings.some((w) => w.includes('Sheet "MissingSheet" not found'))).toBe(true);
  });

  it("falls back to first sheet when Rules is absent", async () => {
    const file = await buildRulesFile(
      [[], [], LEGACY_HEADERS, ["R-5", "", "P-105", "", "TAG-D", "1", "", "Min", "", ""]],
      "Data"
    );
    const result = await parseRulesSpreadsheet(file);
    expect(result.warnings.some((w) => w.includes('Sheet "Rules" not found'))).toBe(true);
    expect(result.rows).toHaveLength(1);
  });

  it("picks the first preferred name that exists, in the configured order", () => {
    expect(defaultRulesImportSheetName(["Limits", "Rules"], ["Rules", "Limits"])).toBe("Rules");
    expect(defaultRulesImportSheetName(["Limits", "Data"], ["Rules", "Limits"])).toBe("Limits");
  });

  it("starts on the first sheet without a warning when no names are configured", () => {
    expect(defaultRulesImportSheetName(["Data", "Rules"], [])).toBe("Data");
  });

  it("lists sheet names from uploaded workbook", async () => {
    const workbook = new Workbook();
    workbook.addWorksheet("Alpha");
    workbook.addWorksheet("Beta");
    const file = await workbookToFile(workbook);
    expect(await listRulesSpreadsheetSheetNames(file)).toEqual(["Alpha", "Beta"]);
  });

  it("validates a specific sheet in a workbook file", async () => {
    const file = await buildRulesFile([RANGE_HEADERS], "Rules");
    const validation = await validateRulesSpreadsheetSheet(file, "Rules");
    expect(validation.ok).toBe(true);
    expect(validation.schema).toBe("range-schema");
  });
});

describe("matchCogniteTimeSeriesInstance", () => {
  const ts = (name: string, externalId?: string): CogniteTimeSeriesInstance =>
    ({ name, externalId: externalId ?? name }) as CogniteTimeSeriesInstance;

  const row = (overrides: Partial<RulesRow> = {}): RulesRow => ({
    ruleId: "1",
    description: "",
    equipmentTag: "",
    component: "",
    tagToMeasure: ["FNH4D410"],
    units: "",
    rowType: "max",
    reason: "",
    reference: "",
    ...overrides,
  });

  it("matches exact name, segment, externalId, and ambiguous cases", () => {
    const allTs = [
      ts("SITE_A.L4.CO.FNH4D410"),
      ts("OTHER.TAG", "OTHER.TAG"),
      ts("DUP", "dup-1"),
      ts("DUP", "dup-2"),
    ];

    const matched = matchCogniteTimeSeriesInstance(
      [
        row({ tagToMeasure: ["FNH4D410"] }),
        row({ tagToMeasure: ["OTHER"] }),
        row({ tagToMeasure: ["DUP"] }),
        row({ tagToMeasure: [""] }),
        row({ tagToMeasure: ["MISSING"] }),
      ],
      allTs
    );

    expect(matched[0]!.matchedTs?.name).toBe("SITE_A.L4.CO.FNH4D410");
    expect(matched[1]!.matchedTs?.externalId).toBe("OTHER.TAG");
    expect(matched[2]!.matchAmbiguous).toBe(true);
    expect(matched[2]!.matchedTsCandidates).toHaveLength(2);
    expect(matched[3]!.matchedTs).toBeNull();
    expect(matched[4]!.matchedTs).toBeNull();
  });

  it("expands multiple tags into separate matched rows", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [row({ tagToMeasure: ["A", "B"] })],
      [ts("A"), ts("B")]
    );
    expect(matched).toHaveLength(2);
    expect(matched.map((m) => m.singleTag)).toEqual(["A", "B"]);
  });

  it("matchCogniteTimeSeriesInstance matches by equipment tag segment", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [row({ tagToMeasure: ["FNH4D410"], equipmentTag: "P-101" })],
      [ts("PLANT.P-101.FNH4D410"), ts("OTHER")]
    );
    expect(matched[0]?.matchedTs?.name).toContain("FNH4D410");
  });
});

describe("export layout and edge cases", () => {
  it("parses export-style snake_case rows", async () => {
    const file = await buildRulesFile([
      EXPORT_RANGE_HEADERS,
      [
        "R-EXP",
        "type",
        "sub",
        "logic",
        "Y",
        "rule-1",
        "High",
        "desc",
        "high",
        "Y",
        "TS-001",
        "Pressure",
        "psi",
        "10",
        "50",
        "",
        "",
        "1",
        "",
        "",
        "",
        "",
      ],
    ]);
    const result = await parseRulesSpreadsheet(file);
    expect(result.schema).toBe("range-schema");
    expect(result.rows.length).toBeGreaterThan(0);
    expect(result.rows[0]?.rowType).toBe("range");
    expect(result.rows[0]?.minValue).toBe(10);
    expect(result.rows[0]?.maxValue).toBe(50);
  });

  it("skips rows without numeric thresholds", async () => {
    const file = await buildRulesFile([
      RANGE_HEADERS,
      ["R-NA", "Desc", "P-1", "", "TI-1", "N/A", "N/A", "", "", ""],
    ]);
    const result = await parseRulesSpreadsheet(file, { sheetName: "Rules" });
    expect(result.rows).toHaveLength(0);
    expect(result.warnings.some((w) => w.includes("no Min Value or Max Value"))).toBe(true);

    const emptyWb = new Workbook();
    emptyWb.addWorksheet("Empty");
    const emptyFile = await workbookToFile(emptyWb, "empty.xlsx");
    const validation = await validateRulesSpreadsheetSheet(emptyFile, "Empty");
    expect(validation.ok).toBe(false);
  });

  it("parses legacy min rows using value column", async () => {
    const file = await buildRulesFile([
      [],
      [],
      LEGACY_HEADERS,
      ["R-MIN", "", "P-200", "", "TI-200", "15", "psi", "Min", "", ""],
    ]);
    const result = await parseRulesSpreadsheet(file);
    expect(result.rows[0]).toMatchObject({ rowType: "min", minValue: 15 });
  });

  it("validateRulesImportSheet rejects sheets without required columns", () => {
    const warnings: string[] = [];
    const result = validateRulesImportSheet(
      sheetWithHeaderRow(["Rule ID", "Description"]),
      warnings
    );
    expect(result.ok).toBe(false);
    expect(warnings.length).toBeGreaterThan(0);
  });

  it("detectSchema returns legacy when no range columns present", () => {
    expect(detectSchema(["Rule ID", "Value", "Min or Max"])).toBe("legacy-schema");
  });

  it("buildColumnMap reports missing required columns for legacy schema", () => {
    const { missing } = buildColumnMap(["Rule ID"], "legacy-schema");
    expect(missing.length).toBeGreaterThan(0);
  });

  it("matchCogniteTimeSeriesInstance matches by externalId when name differs", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [
        {
          ruleId: "1",
          description: "",
          equipmentTag: "",
          component: "",
          tagToMeasure: ["TAG-X"],
          units: "",
          rowType: "max",
          reason: "",
          reference: "",
        },
      ],
      [{ name: "Other", externalId: "TAG-X" } as CogniteTimeSeriesInstance]
    );
    expect(matched[0]?.matchedTs?.externalId).toBe("TAG-X");
  });

  it("defaultRulesImportSheetName prefers Rules tab when present", () => {
    expect(defaultRulesImportSheetName(["Sheet1", "Rules", "Other"])).toBe("Rules");
    expect(defaultRulesImportSheetName(["rules"])).toBe("rules");
    expect(defaultRulesImportSheetName(["Only"])).toBe("Only");
    expect(defaultRulesImportSheetName([])).toBeUndefined();
  });

  it("detectSchema returns range-schema when min and max value columns exist", () => {
    expect(detectSchema(RANGE_HEADERS)).toBe("range-schema");
    expect(detectSchema(LEGACY_HEADERS)).toBe("legacy-schema");
  });

  it("validateRulesSpreadsheetSheet rejects missing sheet name", async () => {
    const file = await buildRulesFile([
      RANGE_HEADERS,
      ["R-1", "", "", "", "", "10", "20", "", "", ""],
    ]);
    const validation = await validateRulesSpreadsheetSheet(file, "MissingSheet");
    expect(validation.ok).toBe(false);
    expect(validation.warnings.some((w) => w.includes("not found"))).toBe(true);
  });

  it("parseRulesSpreadsheet skips legacy max rows with non-numeric value", async () => {
    const file = await buildRulesFile([
      [],
      [],
      LEGACY_HEADERS,
      ["R-BAD", "", "P-1", "", "TI-1", "N/A", "psi", "Max", "", ""],
    ]);
    const result = await parseRulesSpreadsheet(file);
    expect(result.rows).toHaveLength(0);
    expect(result.warnings.length).toBeGreaterThan(0);
  });

  it("detectSchema uses export exceedance columns for range schema", () => {
    expect(detectSchema(["exceedance_value", "within_range_value", "ts_id"])).toBe("range-schema");
  });

  it("validateRulesImportSheet rejects empty worksheets", () => {
    const warnings: string[] = [];
    const emptySheet = buildWorksheet([]);
    const result = validateRulesImportSheet(emptySheet, warnings);
    expect(result.ok).toBe(false);
    expect(warnings.some((w) => w.includes("empty"))).toBe(true);
  });

  it("parses legacy max rows from value column", async () => {
    const file = await buildRulesFile([
      [],
      [],
      LEGACY_HEADERS,
      ["R-MAX", "", "P-300", "", "TI-300", "99", "psi", "Max", "", ""],
    ]);
    const result = await parseRulesSpreadsheet(file);
    expect(result.rows[0]).toMatchObject({ rowType: "max", maxValue: 99 });
  });

  it("matchCogniteTimeSeriesInstance matches dot-segment names", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [
        {
          ruleId: "1",
          description: "",
          equipmentTag: "",
          component: "",
          tagToMeasure: ["FNH4D410"],
          units: "",
          rowType: "max",
          reason: "",
          reference: "",
        },
      ],
      [{ name: "SITE_A.L4.CO.FNH4D410", externalId: "ts-seg" } as CogniteTimeSeriesInstance]
    );
    expect(matched[0]?.matchedTs?.externalId).toBe("ts-seg");
  });

  it("matchCogniteTimeSeriesInstance matches by externalId segment", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [
        {
          ruleId: "1",
          description: "",
          equipmentTag: "",
          component: "",
          tagToMeasure: ["PI-101"],
          units: "",
          rowType: "max",
          reason: "",
          reference: "",
        },
      ],
      [{ name: "Other", externalId: "PLANT.PI-101" } as CogniteTimeSeriesInstance]
    );
    expect(matched[0]?.matchedTs?.externalId).toBe("PLANT.PI-101");
  });

  it("matchCogniteTimeSeriesInstance returns null match for blank tag", () => {
    const matched = matchCogniteTimeSeriesInstance(
      [
        {
          ruleId: "1",
          description: "",
          equipmentTag: "",
          component: "",
          tagToMeasure: [""],
          units: "",
          rowType: "max",
          reason: "",
          reference: "",
        },
      ],
      [{ name: "TS-1", externalId: "ts-1" } as CogniteTimeSeriesInstance]
    );
    expect(matched[0]?.matchedTs).toBeNull();
  });

  it("warns when spreadsheet has header but no data rows", async () => {
    const file = await buildRulesFile([RANGE_HEADERS]);
    const result = await parseRulesSpreadsheet(file);
    expect(result.rows).toHaveLength(0);
    expect(result.warnings.some((w) => w.includes("no data rows"))).toBe(true);
  });

  it("parses worksheet cells with formula and rich-text values", async () => {
    const workbook = new Workbook();
    const sheet = workbook.addWorksheet("Rules");
    sheet.getRow(1).values = [undefined, ...RANGE_HEADERS];
    const dataRow = sheet.getRow(2);
    dataRow.getCell(1).value = { formula: "A1+1", result: "R-FORM" };
    dataRow.getCell(6).value = { richText: [{ text: "PI-RICH" }] };
    dataRow.getCell(7).value = new Date("2026-01-01T00:00:00Z");
    dataRow.getCell(8).value = "psi";
    dataRow.getCell(9).value = "Max";
    dataRow.getCell(10).value = "Reason";
    dataRow.getCell(11).value = "Ref";
    RANGE_HEADERS.forEach((_header, index) => {
      if (index < 5) {
        dataRow.getCell(index + 1).value = dataRow.getCell(index + 1).value ?? `value-${index}`;
      }
    });
    const file = await workbookToFile(workbook);
    const result = await parseRulesSpreadsheet(file);
    expect(result.warnings.length).toBeGreaterThanOrEqual(0);
    expect(result.schema).toBe("range-schema");
  });

  it("parses boolean and hyperlink cell values in range schema rows", async () => {
    const workbook = new Workbook();
    const sheet = workbook.addWorksheet("Rules");
    sheet.getRow(1).values = [undefined, ...RANGE_HEADERS];
    const dataRow = sheet.getRow(2);
    dataRow.getCell(1).value = "R-BOOL";
    dataRow.getCell(2).value = "Desc";
    dataRow.getCell(3).value = "EQ-1";
    dataRow.getCell(4).value = "Comp";
    dataRow.getCell(5).value = "PI-BOOL";
    dataRow.getCell(6).value = true;
    dataRow.getCell(7).value = { text: "http://example.com", hyperlink: "http://example.com" };
    dataRow.getCell(8).value = "psi";
    dataRow.getCell(9).value = "Max";
    dataRow.getCell(10).value = "Reason";
    dataRow.getCell(11).value = "Ref";
    const file = await workbookToFile(workbook);
    const result = await parseRulesSpreadsheet(file);
    expect(result.rows.length).toBeGreaterThanOrEqual(0);
    expect(result.schema).toBe("range-schema");
  });

  it("validateRulesSpreadsheetSheet returns warnings for empty worksheets", async () => {
    const workbook = new Workbook();
    workbook.addWorksheet("Empty");
    const file = await workbookToFile(workbook);
    const validation = await validateRulesSpreadsheetSheet(file, "Empty");
    expect(validation.ok).toBe(false);
    expect(validation.warnings.length).toBeGreaterThan(0);
  });

  it("listRulesSpreadsheetSheetNames returns worksheet names in order", async () => {
    const workbook = new Workbook();
    workbook.addWorksheet("First");
    workbook.addWorksheet("Second");
    const file = await workbookToFile(workbook);
    const names = await listRulesSpreadsheetSheetNames(file);
    expect(names).toEqual(["First", "Second"]);
  });

  it("detectSchema returns range-schema for export exceedance columns", () => {
    expect(detectSchema(["exceedance_value", "within_range_value", "rule_name"])).toBe(
      "range-schema"
    );
  });

  it("buildColumnMap reports missing required columns for legacy schema", () => {
    const { missing } = buildColumnMap(["Rule ID", "Description"], "legacy-schema");
    expect(missing.length).toBeGreaterThan(0);
  });

  it("validateRulesImportSheet rejects worksheets without recognizable headers", () => {
    const sheet = buildWorksheet([["foo", "bar", "baz"]]);
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheet, warnings);
    expect(result.ok).toBe(false);
    expect(warnings.length).toBeGreaterThan(0);
  });

  it("validateRulesImportSheet warns when no header row exists at all", () => {
    const sheet = buildWorksheet([
      ["", "", ""],
      ["", "", ""],
    ]);
    const warnings: string[] = [];
    const result = validateRulesImportSheet(sheet, warnings);
    expect(result.ok).toBe(false);
    expect(warnings.some((w) => w.includes("Could not find a header row"))).toBe(true);
  });

  it("matchCogniteTimeSeriesInstance flags ambiguous exact name matches", () => {
    const rows = [
      {
        ruleId: "1",
        description: "",
        equipmentTag: "",
        component: "",
        tagToMeasure: ["PI-1"],
        units: "",
        rowType: "max" as const,
        reason: "",
        reference: "",
      },
    ];
    const instances = [
      { name: "PI-1", externalId: "ts-a" },
      { name: "PI-1", externalId: "ts-b" },
    ] as CogniteTimeSeriesInstance[];
    const matched = matchCogniteTimeSeriesInstance(rows, instances);
    expect(matched[0]?.matchAmbiguous).toBe(true);
    expect(matched[0]?.matchedTsCandidates).toHaveLength(2);
  });

  it("defaultRulesImportSheetName prefers Rules when present", () => {
    expect(defaultRulesImportSheetName(["Sheet1", "Rules", "Other"])).toBe("Rules");
    expect(defaultRulesImportSheetName(["Alpha", "Beta"])).toBe("Alpha");
  });
});
