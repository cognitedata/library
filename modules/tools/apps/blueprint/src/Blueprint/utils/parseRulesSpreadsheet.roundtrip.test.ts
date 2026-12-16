import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseRulesSpreadsheet } from "@/Blueprint/utils/parseRulesSpreadsheet";
import { Workbook } from "exceljs";
import { describe, expect, it } from "vitest";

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

/** Guards the exceljs dependency (and its overridden unzipper) on the Node entry (vitest externalises exceljs, so the lib/ build is used, not the browser bundle). */
describe("parseRulesSpreadsheet xlsx round trip (Node)", () => {
  it("writes an .xlsx file with exceljs, reads it back from disk and parses the rows", async () => {
    const workbook = new Workbook();
    const sheet = workbook.addWorksheet("Rules");
    const rows = [
      RANGE_HEADERS,
      ["R-1", "High temp", "P-101", "Pump", "TI101", "10", "50", "degF", "Safety", "Ref-1"],
      ["R-2", "Pressure", "P-102", "Vessel", "PI201; PI202", "1", "9", "psi", "", ""],
    ];
    rows.forEach((row, index) => {
      sheet.getRow(index + 1).values = [undefined, ...row];
    });

    const dir = await mkdtemp(join(tmpdir(), "rules-roundtrip-"));
    const path = join(dir, "rules.xlsx");
    let bytes: Buffer;
    try {
      await workbook.xlsx.writeFile(path);
      bytes = await readFile(path);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }

    const file = new File([new Uint8Array(bytes)], "rules.xlsx");
    const result = await parseRulesSpreadsheet(file, { sheetName: "Rules" });

    expect(result.schema).toBe("range-schema");
    expect(result.warnings).toEqual([]);
    expect(result.rows).toHaveLength(2);
    expect(result.rows[0]).toMatchObject({
      ruleId: "R-1",
      equipmentTag: "P-101",
      tagToMeasure: ["TI101"],
      minValue: 10,
      maxValue: 50,
      units: "degF",
      rowType: "range",
    });
    expect(result.rows[1]).toMatchObject({
      ruleId: "R-2",
      tagToMeasure: ["PI201", "PI202"],
      minValue: 1,
      maxValue: 9,
    });
    expect(result.byAsset.get("P-102")).toHaveLength(1);
  });
});
