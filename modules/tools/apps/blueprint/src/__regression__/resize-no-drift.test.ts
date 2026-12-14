import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";

/**
 * Resizing a shape whose outline keeps its screen width (annotations, linked shapes) made the
 * corner opposite the dragged handle creep: Konva scaled the fixed-width outline margin along
 * with the shape. The fixed corner must stay put.
 */

const BLUEPRINT = [
  {
    className: "Rect",
    attrs: {
      id: "r1",
      type: "RECT",
      name: "drawing",
      x: 400,
      y: 300,
      width: 200,
      height: 120,
      stroke: "#ff0000",
      strokeWidth: 3,
      strokeScaleEnabled: false,
    },
  },
];

describe("resizing a shape with a fixed-width outline", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("regression-host");
    ornate = new CogniteOrnate({ container: "#regression-host" });
    ornate.import(structuredClone(BLUEPRINT) as never);
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  const dragCorner = (handle: string, dx: number, dy: number) => {
    const transformer = ornate.transformer;
    const anchor = transformer.findOne(`.${handle}`) as Konva.Node;
    const start = anchor.getAbsolutePosition();
    const pointer = { ...start };
    vi.spyOn(ornate.stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
    anchor.fire("mousedown", { evt: new MouseEvent("mousedown") });
    pointer.x = start.x + dx;
    pointer.y = start.y + dy;
    window.dispatchEvent(new MouseEvent("mousemove"));
    window.dispatchEvent(new MouseEvent("mouseup"));
  };

  /** Position, size, scale and rotation as numbers (an unset attribute reads as its default). */
  const snapshot = (node: Konva.Node) => ({
    x: node.x() + 0,
    y: node.y() + 0,
    width: node.width(),
    height: node.height(),
    scaleX: node.scaleX(),
    scaleY: node.scaleY(),
    rotation: node.rotation() + 0,
  });

  const geometryTopLeft = (node: Konva.Node) => node.getAbsoluteTransform().point({ x: 0, y: 0 });

  it("a 40 px corner drag leaves the opposite corner where it was, and undo restores the shape", () => {
    ornate.stage.scale({ x: 0.62, y: 0.62 });
    const rect = ornate.getNodeById("r1") as Konva.Rect;
    ornate.transformer.setSelectedNodes([rect] as never);
    const before = snapshot(rect);
    const corner = geometryTopLeft(rect);

    dragCorner("bottom-right", 40, 40);

    const after = geometryTopLeft(rect);
    expect(Math.hypot(after.x - corner.x, after.y - corner.y)).toBeLessThan(0.01);
    expect(rect.width() * rect.scaleX()).toBeGreaterThan(200);

    expect(ornate.history.canUndo).toBe(true);
    ornate.history.undo();
    const restored = ornate.getNodeById("r1") as Konva.Rect;
    expect(snapshot(restored)).toEqual(before);
  });
});
