import { syncTsRuleTintOverlay } from "@/Blueprint/utils/canvas-rule-apply";
import { executeToggleLock } from "@/ornate/actions/execute";
import { changeAttachment } from "@/ornate/attachment";
import { buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import { syncLockBadges } from "@/ornate/lock/lock-badge";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import { Text } from "@/ornate/shapes/text/text";
import { applyTextResize } from "@/ornate/utils/text-resize";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

describe("sheets, linked drawings and locks", () => {
  let ornate: CogniteOrnate;
  beforeEach(() => {
    mountOrnateContainer("sheet-fixes");
    ornate = new CogniteOrnate({ container: "#sheet-fixes" });
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const sheet = (id: string) => {
    const group = new Konva.Group({ id, type: "FILE_URL" });
    ornate.layers.main.add(group);
    return group;
  };
  const order = () => ornate.layers.main.getChildren().map((c) => c.id());
  const node = (id: string) => ornate.getNodeById(id) as Konva.Node;

  describe("rule tint of a drawing linked to a time series", () => {
    const linkedDrawing = (groupId: string) =>
      new Rect({
        id: "ts",
        groupId,
        x: 5,
        y: 5,
        width: 30,
        height: 20,
        userGenerated: true,
        coreTimeseriesExternalId: "T",
        manualLink: "timeseries",
      });

    it("sits above the sheet's wrapper on the second sheet", () => {
      sheet("a");
      sheet("b");
      ornate.addShape([linkedDrawing("b")]);
      syncTsRuleTintOverlay(node("ts"), "ts", "rgba(255,0,0,0.5)");
      const stack = order();
      expect(stack.indexOf("ts-rule-tint-ts")).toBe(stack.indexOf("drawings-b") + 1);
      expect(stack.indexOf("ts-rule-tint-ts")).toBeGreaterThan(stack.indexOf("b"));
    });

    it("follows its drawing to another sheet", () => {
      sheet("a");
      sheet("b");
      ornate.addShape([linkedDrawing("a")]);
      syncTsRuleTintOverlay(node("ts"), "ts", "rgba(255,0,0,0.5)");
      expect(changeAttachment(ornate, node("ts"), "b")).toBe(true);
      const stack = order();
      expect(stack.indexOf("ts-rule-tint-ts")).toBe(stack.indexOf("drawings-b") + 1);
    });
  });

  describe("a free time series chip attached to a sheet stacked above it", () => {
    const chip = () =>
      new Rect({
        id: "chip",
        x: 10,
        y: 10,
        width: 100,
        height: 24,
        userGenerated: true,
        name: "drawing",
        coreTimeseriesExternalId: "T",
        zOrder: 3,
      });

    it("ends up above the sheet with no stale zOrder, and undo restores the order", () => {
      ornate.addShape([chip()]);
      sheet("a");
      ornate.history.rebase();
      expect(order()).toEqual(["chip", "a"]);
      expect(changeAttachment(ornate, node("chip"), "a")).toBe(true);
      expect(order().indexOf("chip")).toBeGreaterThan(order().indexOf("a"));
      expect(node("chip").attrs.zOrder).toBeUndefined();
      expect(node("chip").attrs.parentFileId).toBe("a");
      ornate.history.undo();
      expect(order()).toEqual(["chip", "a"]);
    });
  });

  describe("locking a sheet together with what is on it", () => {
    it("writes no hidden item locks, and Unlock leaves nothing frozen", () => {
      const a = sheet("a");
      ornate.addShape([
        new Rect({ id: "drawing", groupId: "a", x: 5, y: 5, width: 30, height: 20 }),
      ]);
      const box = new Konva.Rect({
        id: "ann-shape-a",
        type: "RECT",
        name: "drawing",
        parentFileId: "a",
        width: 5,
        height: 5,
      });
      ornate.layers.main.add(box);
      const selection = [a, node("drawing"), box];

      executeToggleLock(ornate, selection);
      expect([a.attrs.locked, node("drawing").attrs.locked, box.attrs.locked]).toEqual([
        true,
        undefined,
        undefined,
      ]);
      expect(isNodeFrozen(box, buildNodeIndex(ornate))).toBe(true);

      executeToggleLock(ornate, selection);
      const index = buildNodeIndex(ornate);
      expect(a.attrs.locked).toBe(false);
      expect(isNodeFrozen(node("drawing"), index)).toBe(false);
      expect(isNodeFrozen(box, index)).toBe(false);
    });

    it("still locks an item on its own", () => {
      sheet("a");
      ornate.addShape([new Rect({ id: "drawing", groupId: "a", width: 30, height: 20 })]);
      executeToggleLock(ornate, [node("drawing")]);
      expect(node("drawing").attrs.locked).toBe(true);
    });
  });

  describe("undo steps of attachment changes", () => {
    it("keeps two changes within a second as two steps", () => {
      for (const id of ["a", "b", "c"]) sheet(id);
      ornate.addShape([
        new Rect({ id: "x", groupId: "a", x: 5, y: 5, width: 30, height: 20, userGenerated: true }),
      ]);
      ornate.history.rebase();
      changeAttachment(ornate, node("x"), "b");
      changeAttachment(ornate, node("x"), "c");
      expect(ornate.history.getState().undoDepth).toBe(2);
      ornate.history.undo();
      expect(node("x").getParent()?.id()).toBe("drawings-b");
      expect(node("x").attrs.groupId).toBe("b");
    });
  });

  describe("lock badges of many locked items", () => {
    // Counts the tree walks a resync makes instead of timing it: wall-clock limits flake under load.
    it("resyncs a large blueprint in linear time", () => {
      sheet("s");
      const lockedShapes = 3000;
      for (let i = 0; i < lockedShapes; i++) {
        ornate.layers.main.add(
          new Konva.Rect({
            id: `b${i}-shape-s`,
            type: "RECT",
            name: "drawing",
            parentFileId: "s",
            locked: true,
            x: (i % 100) * 60,
            y: Math.floor(i / 100) * 40,
            width: 50,
            height: 30,
          })
        );
      }
      syncLockBadges(ornate.layers.main);
      const spies = [
        vi.spyOn(Konva.Container.prototype, "getChildren"),
        vi.spyOn(Konva.Node.prototype, "getParent"),
        vi.spyOn(Konva.Node.prototype, "zIndex"),
        vi.spyOn(Konva.Node.prototype, "getLayer"),
      ];
      syncLockBadges(ornate.layers.main);
      const walks = spies.map((spy) => spy.mock.calls.length);
      for (const spy of spies) spy.mockRestore();
      // A resync that changes nothing is one scan: a constant number of tree walks per locked item
      // (4 parent lookups and 2 index lookups each today), where a quadratic one grows with the count.
      for (const calls of walks) expect(calls).toBeLessThanOrEqual(10 * lockedShapes);
      expect(ornate.layers.main.find(".lock-badge")).toHaveLength(lockedShapes);
    });
  });

  describe("framed text", () => {
    it("tracks a side handle exactly", () => {
      ornate.addShape([
        new Text({
          id: "framed",
          x: 0,
          y: 0,
          text: "hello",
          width: 100,
          fontSize: 18,
          fill: "black",
          textBorder: "#000",
          textBorderWidth: 3,
        }),
        new Text({
          id: "plain",
          x: 0,
          y: 0,
          text: "hello",
          width: 100,
          fontSize: 18,
          fill: "black",
        }),
      ]);
      for (const id of ["plain", "framed"]) {
        const text = node(id) as Konva.Text;
        const before = text.getClientRect().width;
        text.scaleX((before + 50) / before);
        applyTextResize(text, "middle-right");
        expect(text.getClientRect().width - before).toBeCloseTo(50, 6);
      }
    });
  });
});
