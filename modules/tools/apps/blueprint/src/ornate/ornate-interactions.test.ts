import { konvaMouseEvent, mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { CogniteOrnate } from "./ornate";

describe("OrnateInteractions", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("ornate-interactions-test");
    ornate = new CogniteOrnate({ container: "#ornate-interactions-test" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("forwards left-click mouse down to active tool and drags stage on right-click", () => {
    const onMouseDown = vi.fn();
    ornate.activeTool = { ...ornate.tools.RECT, onMouseDown };
    ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());
    expect(onMouseDown).toHaveBeenCalled();

    const startDrag = vi.spyOn(ornate.stage, "startDrag");
    ornate.interactionHandler.onStageMouseDown(konvaMouseEvent({}, 2));
    expect(startDrag).toHaveBeenCalled();
  });

  it("zooms on ctrl+wheel and pans on plain wheel", () => {
    vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({ x: 400, y: 300 });
    const scaleBefore = ornate.stage.scaleX();
    ornate.interactionHandler.onStageMouseWheel({
      evt: { preventDefault: vi.fn(), ctrlKey: true, deltaY: 100 },
    } as never);
    expect(ornate.stage.scaleX()).not.toBe(scaleBefore);

    const yBefore = ornate.stage.y();
    ornate.interactionHandler.onStageMouseWheel({
      evt: { preventDefault: vi.fn(), ctrlKey: false, deltaX: 0, deltaY: 50 },
    } as never);
    expect(ornate.stage.y()).not.toBe(yBefore);
  });
});
