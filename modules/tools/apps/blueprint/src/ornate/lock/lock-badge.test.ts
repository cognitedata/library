import { createCanvas } from "canvas";
import Konva from "konva";
import { SceneCanvas } from "konva/lib/Canvas";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { mountOrnateContainer } from "@/test-utils/konva-mock";

import { destroyDecorationsForHosts } from "../arrange/arrange";
import { CogniteOrnate } from "../ornate";
import { setUserHidden } from "../visibility";
import { buildNodeIndex } from "./frozen";
import {
  LOCK_BADGE_INSET_PX,
  LOCK_BADGE_NAME,
  LOCK_BADGE_SIZE_PX,
  isPointOnLockBadge,
  lockBadgeRect,
  removeLockBadges,
  syncLockBadges,
} from "./lock-badge";

/** A scene canvas backed by node-canvas, so what was drawn can be read back. */
function readableSceneCanvas(width: number, height: number): SceneCanvas {
  const spy = vi
    .spyOn(Konva.Util, "createCanvasElement")
    .mockImplementation(() => Object.assign(createCanvas(1, 1), { style: {} }) as never);
  try {
    return new SceneCanvas({ width, height, pixelRatio: 1 });
  } finally {
    spy.mockRestore();
  }
}

describe("lock badge", () => {
  let ornate: CogniteOrnate;
  let layer: Konva.Layer;

  beforeEach(() => {
    mountOrnateContainer("lock-badge-host");
    ornate = new CogniteOrnate({ container: "#lock-badge-host" });
    layer = ornate.layers.main;
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  /** A document as loaded: a FILE_URL group laid out from its origin, title above the sheet. */
  const addDocument = (id: string, attrs: Record<string, unknown> = {}) => {
    const doc = new Konva.Group({
      id,
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 200,
      ...attrs,
    });
    doc.add(new Konva.Rect({ width: 800, height: 600, preventSerialize: true }));
    doc.add(new Konva.Text({ y: -60, text: "Sheet.pdf", preventSerialize: true }));
    layer.add(doc);
    return doc;
  };

  const badges = () => layer.getChildren((child) => child.name() === LOCK_BADGE_NAME);
  const badgePoint = (doc: Konva.Node) => {
    const { x, y, size } = lockBadgeRect(doc, layer);
    return { x: x + size / 2, y: y + size / 2 };
  };

  it("shows one badge on each locked document and none on unlocked ones", () => {
    const locked = addDocument("doc-locked", { locked: true });
    addDocument("doc-open");
    syncLockBadges(layer);
    syncLockBadges(layer);

    expect(badges()).toHaveLength(1);
    const [badge] = badges();
    expect(badge.attrs.decorationOf).toBe("doc-locked");
    expect(badge.attrs.preventSerialize).toBe(true);
    expect(badge.listening()).toBe(false);
    expect(badge.zIndex()).toBe(locked.zIndex() + 1);
  });

  it("appears on lock and disappears on unlock", () => {
    const doc = addDocument("doc");
    syncLockBadges(layer);
    expect(badges()).toHaveLength(0);

    doc.setAttr("locked", true);
    syncLockBadges(layer);
    expect(badges()).toHaveLength(1);
    expect(isPointOnLockBadge(layer, badgePoint(doc))).toBe(true);

    doc.setAttr("locked", false);
    // Hidden from the next draw on, before the badge itself is removed.
    expect(isPointOnLockBadge(layer, badgePoint(doc))).toBe(false);
    syncLockBadges(layer);
    expect(badges()).toHaveLength(0);
  });

  it("is a small tile: 14 px on screen, inset 4 px", () => {
    expect(LOCK_BADGE_SIZE_PX).toBe(14);
    expect(LOCK_BADGE_INSET_PX).toBe(4);
  });

  it("sits at the sheet's top-left corner, keeps its size on screen and follows the document", () => {
    const doc = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    expect(lockBadgeRect(doc, layer)).toEqual({
      x: 100 + LOCK_BADGE_INSET_PX,
      y: 200 + LOCK_BADGE_INSET_PX,
      size: LOCK_BADGE_SIZE_PX,
    });

    ornate.stage.scale({ x: 0.5, y: 0.5 });
    expect(lockBadgeRect(doc, layer)).toEqual({
      x: 100 + 2 * LOCK_BADGE_INSET_PX,
      y: 200 + 2 * LOCK_BADGE_INSET_PX,
      size: 2 * LOCK_BADGE_SIZE_PX,
    });

    doc.position({ x: 400, y: 50 });
    expect(lockBadgeRect(doc, layer).x).toBe(400 + 2 * LOCK_BADGE_INSET_PX);
    expect(isPointOnLockBadge(layer, badgePoint(doc))).toBe(true);
  });

  it("paints a padlock on the corner, and nothing while the document is hidden", () => {
    const doc = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    const [badge] = badges();
    const paint = () => {
      const canvas = readableSceneCanvas(1024, 768);
      badge.drawScene(canvas);
      return (x: number, y: number) => canvas.getContext().getImageData(x, y, 1, 1).data;
    };
    const left = 100 + LOCK_BADGE_INSET_PX;
    const top = 200 + LOCK_BADGE_INSET_PX;

    const shown = paint();
    expect(shown(left + 2, top + 2)).toEqual(new Uint8ClampedArray([255, 255, 255, 255]));
    expect(shown(left + 7, top + 9)[0]).toBeLessThan(80);
    expect(shown(left - 3, top - 3)[3]).toBe(0);

    setUserHidden(doc, true);
    expect(paint()(left + 7, top + 9)[3]).toBe(0);
  });

  it("hides on another page of the document its host belongs to", () => {
    const doc = addDocument("doc", { PDFCurrentPage: 1 });
    const box = new Konva.Rect({
      id: "box",
      type: "RECT",
      x: 300,
      y: 300,
      width: 50,
      height: 50,
      parentFileId: "doc",
      pageNumber: 2,
      locked: true,
    });
    layer.add(box);
    syncLockBadges(layer);
    expect(isPointOnLockBadge(layer, badgePoint(box))).toBe(false);
    doc.setAttr("PDFCurrentPage", 2);
    expect(isPointOnLockBadge(layer, badgePoint(box))).toBe(true);
  });

  it("works for any locked node, a drawing in a document's group included", () => {
    const doc = addDocument("doc");
    const wrapper = new Konva.Group({ id: "drawings-doc", type: "GROUP", wrapsFileId: "doc" });
    const drawing = new Konva.Rect({ id: "d", type: "RECT", x: 10, y: 20, width: 40, height: 30 });
    wrapper.add(drawing);
    layer.add(wrapper);
    drawing.setAttr("locked", true);
    syncLockBadges(layer);

    const [badge] = badges();
    expect(badge.getParent()).toBe(layer);
    expect(badge.zIndex()).toBe(wrapper.zIndex() + 1);
    expect(lockBadgeRect(drawing, layer)).toMatchObject({ x: 10 + LOCK_BADGE_INSET_PX });
    expect(doc.attrs.locked).toBeUndefined();
  });

  it("is never saved, indexed or recorded as an undo step", () => {
    ornate.history.rebase();
    addDocument("doc", { locked: true });
    ornate.history.rebase();
    syncLockBadges(layer);

    expect(JSON.stringify(ornate.export())).not.toContain(LOCK_BADGE_NAME);
    expect(JSON.stringify(ornate.exportByLayer())).not.toContain(LOCK_BADGE_NAME);
    const indexed = [...buildNodeIndex(ornate).values()].flat();
    expect(indexed.some((node) => node.name() === LOCK_BADGE_NAME)).toBe(false);
    ornate.emitSaveEvent();
    expect(ornate.history.canUndo).toBe(false);
  });

  it("goes away with its document", () => {
    const doc = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    destroyDecorationsForHosts(ornate, [doc]);
    expect(badges()).toHaveLength(0);
  });

  it("moves to a document that was rebuilt (re-imported) and drops stale badges", () => {
    const first = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    first.destroy();
    const rebuilt = addDocument("doc", { locked: true, x: 500 });
    syncLockBadges(layer);
    expect(badges()).toHaveLength(1);
    expect(isPointOnLockBadge(layer, badgePoint(rebuilt))).toBe(true);
  });

  it("redraws only when a badge came or went (it runs on every save)", () => {
    const doc = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    const draw = vi.spyOn(layer, "batchDraw");
    syncLockBadges(layer);
    expect(draw).not.toHaveBeenCalled();
    doc.setAttr("locked", false);
    draw.mockClear();
    syncLockBadges(layer);
    expect(draw).toHaveBeenCalled();
  });

  it("forgets badges that a canvas reload took off the canvas", () => {
    const doc = addDocument("doc", { locked: true });
    syncLockBadges(layer);
    const point = badgePoint(doc);
    ornate.reset();
    expect(isPointOnLockBadge(layer, point)).toBe(false);
    addDocument("doc", { locked: true });
    syncLockBadges(layer);
    expect(badges()).toHaveLength(1);
  });

  it("removeLockBadges clears every badge", () => {
    addDocument("a", { locked: true });
    addDocument("b", { locked: true, x: 2000 });
    syncLockBadges(layer);
    expect(badges()).toHaveLength(2);
    removeLockBadges(layer);
    expect(badges()).toHaveLength(0);
  });
});
