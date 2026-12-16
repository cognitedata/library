import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";
import { deleteSelectedShapes } from "@/ornate/react/components/context-menu/controls/delete-selected-shapes";
import { Rect } from "@/ornate/shapes";

describe("bulk delete", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("bulk-delete-host");
    ornate = new CogniteOrnate({ container: "#bulk-delete-host" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("deletes 5,000 shapes quickly, with their hosted annotations, in one undo step", () => {
    const shapes = Array.from(
      { length: 5000 },
      (_, i) => new Rect({ id: `r${i}`, x: i, y: 0, width: 5, height: 5, name: "drawing" })
    );
    // Every 10th shape hosts an annotation-style child.
    const hosted = Array.from(
      { length: 500 },
      (_, i) =>
        new Rect({
          id: `h${i}`,
          x: 0,
          y: 10,
          width: 2,
          height: 2,
          parentAssetShapeId: `r${i * 10}`,
        })
    );
    ornate.addShape([...shapes, ...hosted]);
    ornate.history.rebase();
    const exportSpy = vi.spyOn(ornate, "export");

    const started = performance.now();
    const result = deleteSelectedShapes(
      shapes.map((s) => s.shape),
      ornate,
      () => undefined
    );
    const elapsed = performance.now() - started;

    expect(result.removedCount).toBe(5500);
    expect(ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize)).toHaveLength(
      0
    );
    expect(ornate.history.getState().undoLabel).toBeDefined();
    expect(exportSpy).toHaveBeenCalledTimes(1);
    // Was quadratic (badge lookup and dependency scans per node); generous budget for CI.
    expect(elapsed).toBeLessThan(3000);
  });
});
