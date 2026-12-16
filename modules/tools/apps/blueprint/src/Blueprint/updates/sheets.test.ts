import type { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { listBlueprintSheets, sheetLabel } from "./sheets";
import { addTestSheet, createTestCanvas } from "./test-fixtures";

describe("listBlueprintSheets", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("sheets-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("lists every sheet in canvas order, including sheets inside groups, and nothing else", () => {
    addTestSheet(ornate, { id: "sheet-a", file: "a.pdf" });
    ornate.addShape([new Rect({ id: "rect-1" })]);
    const group = new Konva.Group({ id: "group-1", type: "GROUP" });
    group.add(new Konva.Group({ id: "sheet-b", type: "FILE_URL", fileName: "b.pdf" }));
    ornate.layers.main.add(group);

    expect(listBlueprintSheets(ornate).map((sheet) => [sheet.id, sheet.label])).toEqual([
      ["sheet-a", "a.pdf"],
      ["sheet-b", "b.pdf"],
    ]);
  });

  it("lists only the sheet in scope", () => {
    addTestSheet(ornate, { id: "sheet-a", file: "a.pdf" });
    addTestSheet(ornate, { id: "sheet-b", file: "b.pdf" });

    expect(listBlueprintSheets(ornate, { sheetId: "sheet-b" }).map((sheet) => sheet.id)).toEqual([
      "sheet-b",
    ]);
    expect(listBlueprintSheets(ornate, { sheetId: "gone" })).toEqual([]);
  });
});

describe("sheetLabel", () => {
  const label = (attrs: Record<string, unknown>) =>
    sheetLabel(new Konva.Group({ type: "FILE_URL", ...attrs }));

  it("names the sheet by its file, with the page when the document has several", () => {
    expect(label({ fileName: "a.pdf" })).toBe("a.pdf");
    expect(label({ fileName: "a.pdf", PDFMaxPages: 3, pageNumber: 2 })).toBe("a.pdf (page 2)");
    expect(label({ fileName: "a.pdf", splitPage: true, pageNumber: 4 })).toBe("a.pdf (page 4)");
  });

  it("falls back to the file's external id, then to a generic name", () => {
    expect(label({ fileReference: { space: "sp", externalId: "068-195.pdf" } })).toBe(
      "068-195.pdf"
    );
    expect(label({ fileName: "  " })).toBe("Untitled sheet");
  });
});
