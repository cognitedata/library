import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  addAnnotationShapesInChunks,
  diagramAnnotationPreviewBoundsOnMainLayer,
} from "@/Blueprint/utils/annotation-canvas";
import { CogniteOrnate } from "@/ornate";
import { applyFileCascade } from "@/ornate/actions/cascade";
import { Rect } from "@/ornate/shapes";

describe("annotation chunk placement regression", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.useFakeTimers();
    mountOrnateContainer("chunk-placement-host");
    ornate = new CogniteOrnate({ container: "#chunk-placement-host" });
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.useRealTimers();
  });

  it("moving the sheet between chunks places every rect over its preview", () => {
    const sheet = new Konva.Group({
      id: "sheet-chunk-test",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 100,
    });
    ornate.layers.main.add(sheet);

    // Create 200 previews and shapes (chunkSize 150 -> 2 chunks)
    const count = 200;
    const previews: Konva.Node[] = [];
    const shapes: Rect[] = [];

    for (let i = 0; i < count; i++) {
      const p = new Konva.Rect({
        id: `prev-${i}`,
        x: (i % 20) * 10,
        y: Math.floor(i / 20) * 10,
        width: 8,
        height: 8,
        name: "annotation",
      });
      sheet.add(p);
      previews.push(p);

      const r = new Rect({
        id: `rect-${i}`,
        x: 0,
        y: 0,
        width: 8,
        height: 8,
        parentFileId: "sheet-chunk-test",
        name: "drawing",
      });
      shapes.push(r);
    }

    addAnnotationShapesInChunks(ornate, shapes, previews, "sheet-chunk-test", undefined, 150);

    // First chunk (150 shapes) added immediately
    expect(ornate.layers.main.find(".drawing").length).toBe(150);

    // Move the sheet (simulating transformer drag which cascades existing shapes)
    const prev = { x: sheet.x(), y: sheet.y(), scaleX: sheet.scaleX(), scaleY: sheet.scaleY() };
    sheet.x(300);
    sheet.y(350);
    applyFileCascade(ornate, sheet, prev, [sheet]);

    // Run remaining timers for second chunk
    vi.runAllTimers();

    expect(ornate.layers.main.find(".drawing").length).toBe(200);

    // Verify all 200 shapes match their preview's live main layer bounds within 1 px
    for (let i = 0; i < count; i++) {
      const preview = previews[i];
      const shape = shapes[i].shape;
      const expected = diagramAnnotationPreviewBoundsOnMainLayer(preview, ornate.layers.main);

      expect(Math.abs(shape.x() - expected.x)).toBeLessThanOrEqual(1);
      expect(Math.abs(shape.y() - expected.y)).toBeLessThanOrEqual(1);
      expect(Math.abs(shape.width() - expected.width)).toBeLessThanOrEqual(1);
      expect(Math.abs(shape.height() - expected.height)).toBeLessThanOrEqual(1);
    }
  });

  it("defers chunk adding while a gesture is active", () => {
    const sheet = new Konva.Group({
      id: "sheet-gesture-test",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 100,
    });
    ornate.layers.main.add(sheet);

    const count = 200;
    const previews: Konva.Node[] = [];
    const shapes: Rect[] = [];

    for (let i = 0; i < count; i++) {
      const p = new Konva.Rect({
        id: `prev-g-${i}`,
        x: (i % 20) * 10,
        y: Math.floor(i / 20) * 10,
        width: 8,
        height: 8,
        name: "annotation",
      });
      sheet.add(p);
      previews.push(p);

      const r = new Rect({
        id: `rect-g-${i}`,
        x: 0,
        y: 0,
        width: 8,
        height: 8,
        parentFileId: "sheet-gesture-test",
        name: "drawing",
      });
      shapes.push(r);
    }

    let gestureActive = false;
    vi.spyOn(ornate, "isGestureActive").mockImplementation(() => gestureActive);

    addAnnotationShapesInChunks(ornate, shapes, previews, "sheet-gesture-test", undefined, 150);

    // First chunk added
    expect(ornate.layers.main.find(".drawing").length).toBe(150);

    // Gesture becomes active before second chunk fires
    gestureActive = true;
    vi.advanceTimersByTime(10);
    expect(ornate.layers.main.find(".drawing").length).toBe(150);

    // Advance 100ms with gesture still active
    vi.advanceTimersByTime(100);
    expect(ornate.layers.main.find(".drawing").length).toBe(150);

    // Gesture ends
    gestureActive = false;
    vi.advanceTimersByTime(60);

    expect(ornate.layers.main.find(".drawing").length).toBe(200);
  });
});
