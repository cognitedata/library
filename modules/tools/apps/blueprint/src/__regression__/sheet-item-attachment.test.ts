import { getActionAvailability } from "@/ornate/actions/availability";
import {
  executeCopy,
  executeNudge,
  executePaste,
  executeToggleLock,
} from "@/ornate/actions/execute";
import { applyStyleToNodes } from "@/ornate/actions/style";
import { sortContainerByZOrder } from "@/ornate/arrange/z-order";
import { attachmentDisabledReason, changeAttachment } from "@/ornate/attachment";
import {
  attachmentSheet,
  buildNodeIndex,
  isFrozenDrawTarget,
  isNodeFrozen,
} from "@/ornate/lock/frozen";
import { lockBadgeRect } from "@/ornate/lock/lock-badge";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

describe("item attachment and lock", () => {
  let ornate: CogniteOrnate;
  let a: Konva.Group;
  let b: Konva.Group;
  let item: Konva.Node;
  beforeEach(() => {
    mountOrnateContainer("attach");
    ornate = new CogniteOrnate({ container: "#attach" });
    a = new Konva.Group({ id: "a", type: "FILE_URL" });
    b = new Konva.Group({ id: "b", type: "FILE_URL" });
    ornate.layers.main.add(a, b);
    ornate.addShape(
      ["before", "item", "after"].map(
        (id) => new Rect({ id, groupId: "a", x: 45, y: 29, width: 18, height: 7 })
      )
    );
    item = ornate.getNodeById("item")!;
    ornate.groups.a.setAttrs({ x: 86, y: 4, rotation: 23, scaleX: 2, scaleY: 0.6 });
    item.setAttrs({ rotation: 12, offsetX: 2 });
    ornate.transformer.setSelectedNodes([item] as never);
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });
  const state = () => ({ shapes: ornate.export(), wrappers: Object.keys(ornate.groups).sort() });
  const matrix = () => item.getAbsoluteTransform().getMatrix().slice();

  it("preserves the full transform, wrapper registry and stacking order across two undo/redo cycles", () => {
    const start = state();
    const world = matrix();
    expect(changeAttachment(ornate, item, "b")).toBe(true);
    matrix().forEach((v, i) => expect(v).toBeCloseTo(world[i], 9));
    const end = state();
    expect(item.getParent()).toBe(ornate.groups.b);
    for (let i = 0; i < 2; i++) {
      ornate.history.undo();
      expect(state()).toEqual(start);
      expect(item.getParent()).toBe(ornate.groups.a);
      ornate.history.redo();
      expect(state()).toEqual(end);
      expect(item.getParent()).toBe(ornate.groups.b);
    }
    expect(changeAttachment(ornate, item, "")).toBe(true);
    expect(item.getParent()).toBe(ornate.layers.main);
    matrix().forEach((v, i) => expect(v).toBeCloseTo(world[i], 9));
    ornate.history.undo();
    expect(state()).toEqual(end);
  });

  it("locks only eligible items; frozen items still travel with a sheet", () => {
    const free = new Konva.Rect({ id: "free", type: "RECT" });
    ornate.layers.main.add(free);
    expect(executeToggleLock(ornate, [free, item])).toBe(true);
    expect(free.attrs.locked).toBeUndefined();
    expect(item.attrs.locked).toBe(true);
    expect(item.draggable()).toBe(false);
    expect(ornate.transformer.resizeEnabled()).toBe(false);
    expect(applyStyleToNodes(ornate, [item], { fill: "red" })).toBe(0);
    expect(isFrozenDrawTarget(item, buildNodeIndex(ornate))).toBe(false);
    for (const action of ["cut", "nudge"] as const) {
      expect(getActionAvailability(ornate, [item], action).enabled).toBe(false);
    }
    expect(getActionAvailability(ornate, [item], "delete").enabled).toBe(true);
    const before = item.getAbsolutePosition();
    expect(executeNudge(ornate, [a], 9, 12)).toBe(true);
    expect(item.getAbsolutePosition().x).toBeCloseTo(before.x + 9);
    ornate.history.undo();
    expect(item.getAbsolutePosition().x).toBeCloseTo(before.x);
    const bounds = item.getClientRect({ relativeTo: ornate.layers.main });
    const badge = lockBadgeRect(item, ornate.layers.main);
    expect(badge.y + badge.size).toBeLessThan(bounds.y);
    executeCopy(ornate, [item]);
    const [copy] = executePaste(ornate);
    expect(copy.attrs.locked).toBeUndefined();
    expect(copy.attrs.groupId).toBeUndefined();
    expect(
      ornate
        .export()
        .flatMap((n) => n.children ?? [])
        .find((n) => n.attrs.id === "item")?.attrs.locked
    ).toBe(true);
  });

  it("keeps a formerly keyed item above the destination drawings on reload", () => {
    ornate.addShape([new Rect({ id: "under", groupId: "b" })]);
    item.setAttr("zOrder", -100);
    changeAttachment(ornate, item, "b");
    sortContainerByZOrder(ornate.groups.b);
    expect(ornate.groups.b.getChildren().map((node) => node.id())).toEqual(["under", "item"]);
  });

  it("undoes and redoes sheet movement for independently locked document overlays", () => {
    const box = new Konva.Rect({
      id: "box",
      type: "RECT",
      parentFileId: "a",
      x: 14,
      y: 21,
      locked: true,
    });
    ornate.layers.main.add(box);
    ornate.history.rebase();
    executeNudge(ornate, [a], 9, 12);
    expect(box.position()).toEqual({ x: 23, y: 33 });
    ornate.history.undo();
    expect(box.position()).toEqual({ x: 14, y: 21 });
    ornate.history.redo();
    expect(box.position()).toEqual({ x: 23, y: 33 });
    expect(box.attrs.locked).toBe(true);
  });

  it("keeps document annotations and hosted chips attached, including inherited locks", () => {
    const annotation = new Konva.Rect({ id: "box", type: "RECT", parentFileId: "a" });
    const chip = new Konva.Rect({
      id: "ts",
      type: "RECT",
      parentAssetShapeId: "item",
      coreTimeseriesExternalId: "ts",
    });
    ornate.layers.main.add(annotation, chip);
    expect(attachmentDisabledReason(annotation, buildNodeIndex(ornate))).toBe(
      "Annotation boxes belong to their sheet"
    );
    expect(changeAttachment(ornate, annotation, "b")).toBe(false);
    expect(changeAttachment(ornate, chip, "b")).toBe(false);
    expect(changeAttachment(ornate, item, "b")).toBe(true);
    expect(chip.attrs.parentFileId).toBe("b");
    expect(attachmentSheet(chip, buildNodeIndex(ornate))).toBe(b);
    executeToggleLock(ornate, [item]);
    expect(isNodeFrozen(chip, buildNodeIndex(ornate))).toBe(true);
    executeToggleLock(ornate, [b]);
    expect(getActionAvailability(ornate, [item], "lock")).toEqual({
      enabled: false,
      reason: "Sheet is locked",
    });
  });
});
