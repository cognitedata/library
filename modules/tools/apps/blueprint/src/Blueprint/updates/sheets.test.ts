import type { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { listBlueprintSheets, sheetLabel } from "./sheets";
import { addTestSheet, createTestCanvas } from "./test-fixtures";

describe("sheets", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("sheets-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("lists sheets in canvas order including nested groups and filters by scope", () => {
    addTestSheet(ornate, { id: "sheet-a", file: "a.pdf" });
    ornate.addShape([new Rect({ id: "rect-1" })]);
    const group = new Konva.Group({ id: "group-1", type: "GROUP" });
    group.add(new Konva.Group({ id: "sheet-b", type: "FILE_URL", fileName: "b.pdf" }));
    ornate.layers.main.add(group);

    expect(listBlueprintSheets(ornate).map((s) => [s.id, s.label])).toEqual([
      ["sheet-a", "a.pdf"],
      ["sheet-b", "b.pdf"],
    ]);
    expect(listBlueprintSheets(ornate, { sheetId: "sheet-b" }).map((s) => s.id)).toEqual([
      "sheet-b",
    ]);
  });

  it("formats sheet labels with page numbers and fallbacks", () => {
    const label = (attrs: Record<string, unknown>) =>
      sheetLabel(new Konva.Group({ type: "FILE_URL", ...attrs }));
    expect(label({ fileName: "a.pdf", PDFMaxPages: 3, pageNumber: 2 })).toBe("a.pdf (page 2)");
    expect(label({ fileReference: { space: "sp", externalId: "068-195.pdf" } })).toBe(
      "068-195.pdf"
    );
    expect(label({ fileName: "  " })).toBe("Untitled sheet");
  });
});
