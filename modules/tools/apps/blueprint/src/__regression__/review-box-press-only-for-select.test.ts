import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createReviewOverlay } from "@/Blueprint/updates/review-overlay";
import { addTestSheet, createTestCanvas } from "@/Blueprint/updates/test-fixtures";
import type { CogniteOrnate } from "@/ornate/ornate";

// No pdf.js document to release in the test environment.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return { ...actual, releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined) };
});

/**
 * Regression: while the Updates tab was open, a left press on a review highlight box was claimed
 * for the review whatever the tool, so the Hand tool could not pan and the drawing tools could not
 * start (or continue) a shape over a box.
 */
describe("a press on a review box belongs to the review only with the Select tool", () => {
  let ornate: CogniteOrnate;
  let sheet: Konva.Node;

  beforeEach(() => {
    ornate = createTestCanvas("review-press-host");
    sheet = addTestSheet(ornate, { id: "sheet-a" });
    createReviewOverlay(ornate, vi.fn()).setBoxes([
      {
        rowId: "a",
        kind: "added",
        role: "target",
        rect: { x: 100, y: 100, width: 50, height: 20 },
      },
    ]);
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const press = () => {
    ornate.stage.setPointersPositions({ clientX: 110, clientY: 110 });
    const evt = { button: 0, clientX: 110, clientY: 110, preventDefault: vi.fn() };
    ornate.stage.fire("mousedown", { evt, target: sheet });
  };

  it.each(["HAND", "RECT", "LINE", "TEXT"] as const)("hands the press to the %s tool", (name) => {
    const onMouseDown = vi.fn();
    ornate.activeTool = { ...ornate.tools[name], onMouseDown };
    press();
    expect(onMouseDown).toHaveBeenCalledTimes(1);
  });

  it("claims the press for the Select tool", () => {
    const onMouseDown = vi.fn();
    ornate.activeTool = { ...ornate.tools.SELECT, onMouseDown };
    press();
    expect(onMouseDown).not.toHaveBeenCalled();
  });
});
