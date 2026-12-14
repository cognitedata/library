/**
 * REGRESSION: clicking a highlighted box in the Updates tab must only select its row and open its
 * popover. The highlight layer doesn't listen, so the press also reached the Select tool (which
 * selected the sheet or annotation under the box). That is the Select tool only: the drawing tools
 * and Hand still draw and pan over a box (see review-box-press-only-for-select.test.ts).
 */
import type { CogniteOrnate } from "@/ornate/ornate";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createReviewOverlay } from "@/Blueprint/updates/review-overlay";
import { addTestSheet, createTestCanvas } from "@/Blueprint/updates/test-fixtures";

describe("clicking a review highlight", () => {
  let ornate: CogniteOrnate;
  let sheet: Konva.Group;

  beforeEach(() => {
    ornate = createTestCanvas("review-click-through-host");
    sheet = addTestSheet(ornate, { id: "sheet-a" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const click = (x: number, y: number) => {
    const evt = { button: 0, clientX: x, clientY: y, preventDefault: vi.fn() };
    ornate.stage.setPointersPositions({ clientX: x, clientY: y });
    ornate.stage.fire("mousedown", { evt, target: sheet });
    ornate.stage.fire("mouseup", { evt, target: sheet });
  };

  const highlight = () => {
    const onBoxClick = vi.fn();
    createReviewOverlay(ornate, onBoxClick).setBoxes([
      {
        rowId: "row-1",
        kind: "added",
        role: "target",
        rect: { x: 100, y: 100, width: 50, height: 20 },
      },
    ]);
    return onBoxClick;
  };

  it("doesn't select the sheet under the box", () => {
    const onBoxClick = highlight();
    ornate.activeTool = ornate.tools.SELECT;
    const select = vi.spyOn(ornate.transformer, "setSelectedNodes");

    click(110, 110);

    expect(onBoxClick).toHaveBeenCalledTimes(1);
    expect(select).not.toHaveBeenCalled();
  });

  it("leaves the drawing tools alone: they start a drawing over a box", () => {
    const onBoxClick = highlight();
    const onMouseDown = vi.fn();
    ornate.activeTool = { ...ornate.tools.RECT, onMouseDown };

    click(110, 110);

    expect(onMouseDown).toHaveBeenCalledTimes(1);
    expect(onBoxClick).not.toHaveBeenCalled();
  });
});
