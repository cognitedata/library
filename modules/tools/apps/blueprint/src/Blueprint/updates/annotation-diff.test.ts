import type { CogniteOrnate } from "@/ornate/ornate";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  type SheetAnnotationDiff,
  canvasNodeIds,
  diffSheetAnnotations,
  indexDiagramBoxesBySheet,
  isEmptyAnnotationDiff,
} from "./annotation-diff";
import {
  type TestAnnotation,
  addTestSheet,
  annotationFor,
  createTestCanvas,
  hydrateTestBox,
} from "./test-fixtures";

describe("diffSheetAnnotations", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("annotation-diff-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const diffFor = (
    sheet: Konva.Group,
    cdf: TestAnnotation[],
    suppressed: string[] = []
  ): SheetAnnotationDiff =>
    diffSheetAnnotations({
      sheet,
      annotations: cdf.map((input) => annotationFor(sheet.id(), input)),
      boxes: indexDiagramBoxesBySheet(ornate.layers.main).get(sheet.id()) ?? [],
      suppressed: new Set(suppressed),
      canvasIds: canvasNodeIds(ornate.layers.main),
    });

  it("finds nothing when boxes match CDF", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    hydrateTestBox(ornate, sheet, { edge: "e2", x: 0.5 });
    expect(isEmptyAnnotationDiff(diffFor(sheet, [{ edge: "e1" }, { edge: "e2", x: 0.5 }]))).toBe(
      true
    );
  });

  it("reports added, removed, and suppressed annotations", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.3 });
    const diff = diffFor(
      sheet,
      [
        { edge: "e1" },
        { edge: "new", x: 0.8 },
        { edge: "hidden", x: 0.2 },
        { edge: "rejected", status: "rejected" },
      ],
      ["hidden"]
    );
    expect(diff.added.map((a) => a.id)).toEqual(["sheet-a-new"]);
    expect(diff.removed.map((b) => b.id)).toEqual(["sheet-a-gone-shape-sheet-a"]);
  });
});
