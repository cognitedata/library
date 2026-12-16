import { createMockOrnateViewer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { OrnateTransformer } from "./ornate-transformer";

type Point = { x: number; y: number };

function rectWithType(id: string, type: string, extra: Record<string, unknown> = {}) {
  return new Konva.Rect({ id, type, width: 50, height: 50, ...extra });
}

describe("OrnateTransformer", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("initializes hidden", () => {
    const { ornate } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    expect(transformer.visible()).toBe(false);
    transformer.destroy();
  });

  it("initializes without ornateInstance", () => {
    const transformer = new OrnateTransformer();
    expect(transformer.visible()).toBe(false);
    transformer.destroy();
  });

  it("setSelectedNodes selects nodes with blueprint type and shows transformer", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const node = rectWithType("sel-1", "RECT");
    mainLayer.add(node);

    transformer.setSelectedNodes([node] as never);
    expect(transformer.nodes()).toContain(node);
    expect(transformer.visible()).toBe(true);
    transformer.destroy();
  });

  it("a text-only selection has no top or bottom handles, a mixed one keeps all eight", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const text = new Konva.Text({ id: "txt-1", type: "TEXT", text: "Pump" });
    const rect = rectWithType("rect-1", "RECT");
    mainLayer.add(text, rect);

    transformer.setSelectedNodes([text] as never);
    expect(transformer.enabledAnchors()).not.toContain("top-center");
    expect(transformer.enabledAnchors()).not.toContain("bottom-center");
    expect(transformer.enabledAnchors()).toContain("middle-right");

    transformer.setSelectedNodes([text, rect] as never);
    expect(transformer.enabledAnchors()).toHaveLength(8);
    transformer.destroy();
  });

  it("setSelectedNodes hides transformer when no selectable nodes", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    transformer.show();
    transformer.setSelectedNodes([]);
    expect(transformer.visible()).toBe(false);
    transformer.destroy();
  });

  it("setSelectedNodes filters nodes without blueprint type", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const noType = new Konva.Rect({ id: "no-type-1", width: 10, height: 10 });
    mainLayer.add(noType);

    transformer.setSelectedNodes([noType] as never);
    expect(transformer.nodes()).toHaveLength(0);
    transformer.destroy();
  });

  it("setSelectedNodes additive mode deduplicates nodes", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const n1 = rectWithType("n1", "RECT");
    const n2 = rectWithType("n2", "RECT");
    mainLayer.add(n1);
    mainLayer.add(n2);

    transformer.setSelectedNodes([n1] as never);
    transformer.setSelectedNodes([n2] as never, true);
    expect(transformer.nodes().map((n) => n.id())).toContain("n1");
    expect(transformer.nodes().map((n) => n.id())).toContain("n2");
    transformer.destroy();
  });

  it("setSelectedNodes disables resize/rotate when all nodes locked", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const locked = rectWithType("locked-1", "RECT", { locked: true });
    mainLayer.add(locked);

    transformer.setSelectedNodes([locked] as never);
    expect(transformer.resizeEnabled()).toBe(false);
    expect(transformer.rotateEnabled()).toBe(false);
    transformer.destroy();
  });

  it("setSelectedNodes skips unselectable nodes", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const unsel = rectWithType("un-1", "RECT", { unselectable: true });
    mainLayer.add(unsel);

    transformer.setSelectedNodes([unsel] as never);
    expect(transformer.nodes()).toHaveLength(0);
    transformer.destroy();
  });

  it("FILE_URL Group node is selectable via nodeHasSelectableBlueprintType", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({ id: "file-g1", name: "FILE_URL" });
    mainLayer.add(fileGroup);

    transformer.setSelectedNodes([fileGroup] as never);
    expect(transformer.nodes()).toContain(fileGroup);
    transformer.destroy();
  });

  it("destroy does not throw", () => {
    const { ornate } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    expect(() => transformer.destroy()).not.toThrow();
  });

  it("setSelectedNodes resolves forceSelectGroup via stage find", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const parentGroup = new Konva.Group({ id: "parent-g", type: "GROUP" });
    const child = rectWithType("child-1", "RECT", {
      groupId: "parent-g",
      forceSelectGroup: true,
    });
    parentGroup.add(child);
    mainLayer.add(parentGroup);

    transformer.setSelectedNodes([child] as never);
    expect(transformer.nodes().map((n) => n.id())).toContain("parent-g");
    transformer.destroy();
  });

  it("setSelectedNodes resolves forceSelectGroup via parent chain when stage find misses", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const parentGroup = new Konva.Group({ id: "parent-chain", type: "GROUP" });
    const child = rectWithType("child-chain", "RECT", {
      groupId: "parent-chain",
      forceSelectGroup: true,
    });
    parentGroup.add(child);
    mainLayer.add(parentGroup);

    vi.spyOn(ornate.stage, "find").mockReturnValue([] as never);

    transformer.setSelectedNodes([child] as never);
    expect(transformer.nodes().map((n) => n.id())).toContain("parent-chain");
    transformer.destroy();
  });

  it("setSelectedNodes falls back to node when forceSelectGroup target is missing", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const child = rectWithType("orphan-group-child", "RECT", {
      groupId: "missing-group",
      forceSelectGroup: true,
    });
    mainLayer.add(child);
    vi.spyOn(ornate.stage, "find").mockReturnValue([] as never);

    transformer.setSelectedNodes([child] as never);
    expect(transformer.nodes().map((n) => n.id())).toContain("orphan-group-child");
    transformer.destroy();
  });

  it("dragmove translates linked overlays with matching parentFileId", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-drag-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 100,
      width: 200,
      height: 150,
    });
    mainLayer.add(fileGroup);

    const overlay = new Konva.Rect({
      id: "overlay-drag-1",
      parentFileId: "file-drag-1",
      x: 120,
      y: 130,
      width: 20,
      height: 20,
    });
    mainLayer.add(overlay);

    transformer.setSelectedNodes([fileGroup as never]);
    const overlayStartX = overlay.x();
    const overlayStartY = overlay.y();

    transformer.fire("dragstart");
    fileGroup.x(150);
    fileGroup.y(160);
    transformer.fire("dragmove");

    expect(overlay.x()).toBe(overlayStartX + 50);
    expect(overlay.y()).toBe(overlayStartY + 60);
    transformer.destroy();
  });

  it("dragmove scales linked overlays when FILE_URL is resized", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-scale-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 100,
      height: 100,
      scaleX: 1,
      scaleY: 1,
    });
    mainLayer.add(fileGroup);

    const overlay = new Konva.Rect({
      id: "overlay-scale-1",
      parentFileId: "file-scale-1",
      x: 50,
      y: 50,
      width: 20,
      height: 20,
    });
    mainLayer.add(overlay);

    transformer.setSelectedNodes([fileGroup as never]);

    transformer.fire("dragstart");
    fileGroup.scaleX(2);
    fileGroup.scaleY(2);
    transformer.fire("transform");

    expect(overlay.width()).toBe(40);
    expect(overlay.height()).toBe(40);
    transformer.destroy();
  });

  it("dragmove moves ornate.groups drawing wrapper with FILE_URL", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-wrapper-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 10,
      y: 10,
      width: 100,
      height: 100,
    });
    mainLayer.add(fileGroup);

    const drawingWrapper = new Konva.Group({ id: "draw-wrapper", x: 20, y: 20 });
    ornate.groups["file-wrapper-1"] = drawingWrapper;
    mainLayer.add(drawingWrapper);

    transformer.setSelectedNodes([fileGroup as never]);

    transformer.fire("dragstart");
    fileGroup.x(60);
    fileGroup.y(70);
    transformer.fire("dragmove");

    expect(drawingWrapper.x()).toBe(70);
    expect(drawingWrapper.y()).toBe(80);
    transformer.destroy();
  });

  it("moves a drawing wrapper that has its own id (drawings-<id>) by the same delta as its document", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "doc-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 10,
      y: 10,
      width: 100,
      height: 100,
    });
    mainLayer.add(fileGroup);
    const wrapper = new Konva.Group({
      id: "drawings-doc-1",
      type: "GROUP",
      wrapsFileId: "doc-1",
      x: 12,
      y: 14,
    });
    ornate.groups["doc-1"] = wrapper;
    mainLayer.add(wrapper);
    // A second document's wrapper must not move.
    const other = new Konva.Group({ id: "drawings-doc-2", type: "GROUP", wrapsFileId: "doc-2" });
    ornate.groups["doc-2"] = other;
    mainLayer.add(other);

    transformer.setSelectedNodes([fileGroup as never]);
    transformer.fire("dragstart");
    fileGroup.x(40);
    fileGroup.y(25);
    transformer.fire("dragmove");

    expect(wrapper.x()).toBe(12 + 30);
    expect(wrapper.y()).toBe(14 + 15);
    expect(other.x()).toBe(0);
    transformer.destroy();
  });

  it("dragend emits save event on ornate instance", () => {
    const { ornate, mainLayer, emitSaveEvent } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-save-1",
      type: "FILE_URL",
      name: "FILE_URL",
      width: 50,
      height: 50,
    });
    mainLayer.add(fileGroup);
    transformer.setSelectedNodes([fileGroup as never]);

    transformer.fire("dragend");
    expect(emitSaveEvent).toHaveBeenCalled();
    transformer.destroy();
  });

  it("skips FILE_URL nodes that are locked during drag cascade", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-locked-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 100,
      height: 100,
      locked: true,
    });
    mainLayer.add(fileGroup);

    const overlay = new Konva.Rect({
      id: "overlay-locked",
      parentFileId: "file-locked-1",
      x: 10,
      y: 10,
      width: 10,
      height: 10,
    });
    mainLayer.add(overlay);

    transformer.setSelectedNodes([fileGroup as never]);
    const overlayStartX = overlay.x();

    transformer.fire("dragstart");
    fileGroup.x(40);
    transformer.fire("dragmove");

    expect(overlay.x()).toBe(overlayStartX);
    transformer.destroy();
  });

  it("dragmove returns early when transformer has no attached nodes", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    expect(() => transformer.fire("dragmove")).not.toThrow();
    transformer.destroy();
  });

  it("setSelectedNodes ignores nodes with blank blueprint type attrs", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const untyped = rectWithType("blank-type", null as unknown as string);
    untyped.attrs.type = null;
    mainLayer.add(untyped);
    transformer.setSelectedNodes([untyped as never]);
    expect(transformer.visible()).toBe(false);
    transformer.destroy();
  });

  it("setSelectedNodes disables drag and transform handles when readOnly", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    ornate.readOnly = true;
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const node = rectWithType("ro-1", "RECT");
    const setDraggable = vi.spyOn(node, "setDraggable");
    mainLayer.add(node);

    transformer.setSelectedNodes([node] as never);
    expect(setDraggable).toHaveBeenCalledWith(false);
    expect(transformer.resizeEnabled()).toBe(false);
    expect(transformer.rotateEnabled()).toBe(false);
    transformer.destroy();
  });

  describe("dragging from anywhere inside the selection box", () => {
    const setup = (
      node: Konva.Shape,
      configure?: (ornate: ReturnType<typeof createMockOrnateViewer>["ornate"]) => void
    ) => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      configure?.(ornate);
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      mainLayer.add(node);
      transformer.setSelectedNodes([node] as never);
      return { ornate, transformer, back: transformer.findOne(".back") as Konva.Shape };
    };

    it("lets the box itself be grabbed and moved", () => {
      const { transformer, back } = setup(rectWithType("box-1", "RECT"));
      expect(transformer.shouldOverdrawWholeArea()).toBe(true);
      expect(back.draggable()).toBe(true);
      transformer.destroy();
    });

    it("does not let a fully locked selection be dragged by its box", () => {
      const { transformer, back } = setup(rectWithType("box-2", "RECT", { locked: true }));
      expect(back.draggable()).toBe(false);
      transformer.destroy();
    });

    it("keeps the box draggable when only part of the selection is locked", () => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const free = rectWithType("box-free", "RECT");
      const locked = rectWithType("box-locked", "RECT", { locked: true });
      mainLayer.add(free);
      mainLayer.add(locked);
      transformer.setSelectedNodes([free, locked] as never);
      expect((transformer.findOne(".back") as Konva.Shape).draggable()).toBe(true);
      transformer.destroy();
    });

    it("does not let a read-only canvas move anything", () => {
      const { transformer, back } = setup(rectWithType("box-3", "RECT"), (ornate) => {
        ornate.readOnly = true;
      });
      expect(transformer.shouldOverdrawWholeArea()).toBe(false);
      expect(back.draggable()).toBe(false);
      transformer.destroy();
    });

    it("leaves the box alone under the Hand tool so the canvas can be panned", () => {
      const { transformer } = setup(rectWithType("box-4", "RECT"), (ornate) => {
        (ornate as unknown as { activeTool: { name: string } }).activeTool = { name: "HAND" };
      });
      expect(transformer.shouldOverdrawWholeArea()).toBe(false);
      transformer.destroy();
    });
  });

  describe("multi-selection", () => {
    const setup = (select: "one" | "two") => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const a = rectWithType("multi-a", "RECT", { x: 0, y: 0 });
      const b = rectWithType("multi-b", "RECT", { x: 200, y: 100 });
      mainLayer.add(a);
      mainLayer.add(b);
      transformer.setSelectedNodes((select === "one" ? [a] : [a, b]) as never);
      const back = transformer.findOne(".back") as Konva.Shape;
      return { transformer, back };
    };

    /** A context that records the path it is given. */
    const recordPath = () => {
      const calls: string[] = [];
      const context = {
        beginPath: () => calls.push("begin"),
        moveTo: () => calls.push("move"),
        lineTo: () => calls.push("line"),
        closePath: () => calls.push("close"),
        rect: () => calls.push("rect"),
        fillStrokeShape: () => calls.push("paint"),
      };
      return { calls, context: context as unknown as Konva.Context };
    };

    it("can only be moved: no resize or rotate handles", () => {
      const multi = setup("two");
      expect(multi.transformer.resizeEnabled()).toBe(false);
      expect(multi.transformer.rotateEnabled()).toBe(false);
      multi.transformer.destroy();

      const single = setup("one");
      expect(single.transformer.resizeEnabled()).toBe(true);
      expect(single.transformer.rotateEnabled()).toBe(true);
      single.transformer.destroy();
    });

    it("gives each selected node its own outline, not one box around all", () => {
      const { transformer, back } = setup("two");
      const outlines = transformer.selectionOutlines();
      expect(outlines).toHaveLength(2);
      const toAbsolute = back.getAbsoluteTransform();
      const boxes = outlines.map((corners) => {
        const points = corners.map((c) => toAbsolute.point(c));
        const xs = points.map((p) => p.x);
        const ys = points.map((p) => p.y);
        return {
          x: Math.min(...xs),
          y: Math.min(...ys),
          width: Math.max(...xs) - Math.min(...xs),
          height: Math.max(...ys) - Math.min(...ys),
        };
      });
      // Unstroked nodes (like a sheet) are outlined exactly on their own rect.
      expect(boxes[0]).toMatchObject({ x: 0, y: 0, width: 50, height: 50 });
      expect(boxes[1]).toMatchObject({ x: 200, y: 100, width: 50, height: 50 });
      transformer.destroy();
    });

    it("draws and hit-tests one path per node, not the group rectangle", () => {
      const { transformer, back } = setup("two");
      for (const draw of [back.sceneFunc(), back.hitFunc()]) {
        const { calls, context } = recordPath();
        draw?.call(back, context, back);
        expect(calls.filter((c) => c === "close")).toHaveLength(2);
        expect(calls).not.toContain("rect");
        expect(calls).toContain("paint");
      }
      transformer.destroy();
    });

    it("has no hit area in a multi-selection under the Hand tool", () => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      (ornate as unknown as { activeTool: { name: string } }).activeTool = { name: "HAND" };
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const a = rectWithType("hand-a", "RECT");
      const b = rectWithType("hand-b", "RECT", { x: 200 });
      mainLayer.add(a);
      mainLayer.add(b);
      transformer.setSelectedNodes([a, b] as never);
      const back = transformer.findOne(".back") as Konva.Shape;
      const { calls, context } = recordPath();
      back.hitFunc()?.call(back, context, back);
      expect(calls).toEqual([]);
      transformer.destroy();
    });

    it("touches the outer edge of a stroke that keeps its screen width, at any zoom", () => {
      const { ornate, mainLayer, stage } = createMockOrnateViewer();
      stage.scale({ x: 0.25, y: 0.25 });
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const stroked = rectWithType("stroked", "RECT", {
        x: 100,
        y: 100,
        stroke: "red",
        strokeWidth: 4,
        strokeScaleEnabled: false,
      });
      const plain = rectWithType("plain", "RECT", { x: 400, y: 100 });
      mainLayer.add(stroked);
      mainLayer.add(plain);
      transformer.setSelectedNodes([stroked, plain] as never);
      const toAbsolute = (transformer.findOne(".back") as Konva.Shape).getAbsoluteTransform();
      const [strokedBox, plainBox] = transformer.selectionOutlines().map((corners) => {
        const points = corners.map((c) => toAbsolute.point(c));
        const xs = points.map((p) => p.x);
        return { left: Math.min(...xs), right: Math.max(...xs) };
      });
      // The rect is 50 * 0.25 = 12.5 px wide on screen; its 4 px stroke adds 2 px per side.
      expect(strokedBox.right - strokedBox.left).toBeCloseTo(12.5 + 4, 3);
      expect(plainBox.right - plainBox.left).toBeCloseTo(12.5, 3);
      transformer.destroy();
    });

    /** Screen-space axis-aligned bounds of each per-node outline. */
    const outlineBounds = (transformer: OrnateTransformer) => {
      const toAbsolute = (transformer.findOne(".back") as Konva.Shape).getAbsoluteTransform();
      return transformer.selectionOutlines().map((corners) => {
        const points = corners.map((c) => toAbsolute.point(c));
        const xs = points.map((p) => p.x);
        const ys = points.map((p) => p.y);
        return {
          left: Math.min(...xs),
          right: Math.max(...xs),
          top: Math.min(...ys),
          bottom: Math.max(...ys),
        };
      });
    };

    it("keeps a rotated node's outline on the edge of a stroke that keeps its screen width", () => {
      const { ornate, mainLayer, stage } = createMockOrnateViewer();
      stage.scale({ x: 0.5, y: 0.5 });
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const rotated = rectWithType("rot", "RECT", {
        x: 100,
        y: 100,
        rotation: 30,
        stroke: "red",
        strokeWidth: 4,
        strokeScaleEnabled: false,
      });
      const other = rectWithType("other", "RECT", { x: 400, y: 400 });
      mainLayer.add(rotated);
      mainLayer.add(other);
      transformer.setSelectedNodes([rotated, other] as never);
      const toAbsolute = (transformer.findOne(".back") as Konva.Shape).getAbsoluteTransform();
      const outline = transformer.selectionOutlines()[0].map((c) => toAbsolute.point(c));
      const side = (a: Point, b: Point) => Math.hypot(b.x - a.x, b.y - a.y);
      // The rect is 25 px on screen; the 4 px stroke adds 2 px per side. Rotation is kept.
      expect(side(outline[0], outline[1])).toBeCloseTo(25 + 4, 3);
      expect(side(outline[1], outline[2])).toBeCloseTo(25 + 4, 3);
      expect(outline[1].y).not.toBeCloseTo(outline[0].y, 3);
      transformer.destroy();
    });

    it("outlines a straight line by the 4 px its stroke paints", () => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const flat = new Konva.Line({
        id: "flat",
        type: "LINE",
        points: [300, 300, 400, 300],
        stroke: "red",
        strokeWidth: 4,
      });
      const other = rectWithType("other-flat", "RECT");
      mainLayer.add(flat);
      mainLayer.add(other);
      transformer.setSelectedNodes([flat, other] as never);
      const [box] = outlineBounds(transformer);
      expect(box.bottom - box.top).toBeCloseTo(4, 3);
      expect(box.right - box.left).toBeCloseTo(104, 3);
      transformer.destroy();
    });

    it("grows each axis by its own scale for an unevenly scaled node", () => {
      const { ornate, mainLayer } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const squashed = rectWithType("squashed", "RECT", {
        x: 100,
        y: 100,
        scaleX: 2,
        scaleY: 0.5,
        stroke: "red",
        strokeWidth: 8,
        strokeScaleEnabled: false,
      });
      const other = rectWithType("other-uneven", "RECT", { x: 400, y: 400 });
      mainLayer.add(squashed);
      mainLayer.add(other);
      transformer.setSelectedNodes([squashed, other] as never);
      const [box] = outlineBounds(transformer);
      // 100 x 25 px of geometry, plus the 8 px stroke's 4 px on every side.
      expect(box.right - box.left).toBeCloseTo(100 + 8, 3);
      expect(box.bottom - box.top).toBeCloseTo(25 + 8, 3);
      transformer.destroy();
    });

    it("stays flush when the zoom changes after selecting", () => {
      const { ornate, mainLayer, stage } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const stroked = rectWithType("late-zoom", "RECT", {
        x: 100,
        y: 100,
        stroke: "red",
        strokeWidth: 4,
        strokeScaleEnabled: false,
      });
      const other = rectWithType("other-zoom", "RECT", { x: 400, y: 400 });
      mainLayer.add(stroked);
      mainLayer.add(other);
      transformer.setSelectedNodes([stroked, other] as never);
      for (const zoom of [1, 0.25, 2]) {
        stage.scale({ x: zoom, y: zoom });
        const [box] = outlineBounds(transformer);
        expect(box.left, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 3);
        expect(box.right - box.left, `zoom ${zoom}`).toBeCloseTo(50 * zoom + 4, 3);
      }
      transformer.destroy();
    });

    it("measures the outlines once per update, not once per draw", () => {
      const { transformer, back } = setup("two");
      transformer.forceUpdate();
      const first = transformer.selectionOutlines();
      for (const draw of [back.sceneFunc(), back.hitFunc(), back.sceneFunc()]) {
        draw?.call(back, recordPath().context, back);
      }
      expect(transformer.selectionOutlines()).toBe(first);
      transformer.forceUpdate();
      expect(transformer.selectionOutlines()).not.toBe(first);
      transformer.destroy();
    });

    describe("groups", () => {
      /** A group at (100, 100) holding a 50 x 50 rect whose stroke keeps its screen width. */
      const strokedGroup = () => {
        const group = new Konva.Group({ id: "grp", type: "GROUP", x: 100, y: 100 });
        group.add(
          new Konva.Rect({
            width: 50,
            height: 50,
            stroke: "red",
            strokeWidth: 10,
            strokeScaleEnabled: false,
          })
        );
        return group;
      };

      it("outlines a group by its children's strokes, not just their geometry", () => {
        const { ornate, mainLayer, stage } = createMockOrnateViewer();
        stage.scale({ x: 0.5, y: 0.5 });
        const transformer = new OrnateTransformer(ornate);
        mainLayer.add(transformer);
        const group = strokedGroup();
        const other = rectWithType("other-group", "RECT", { x: 400, y: 400 });
        mainLayer.add(group);
        mainLayer.add(other);
        transformer.setSelectedNodes([group, other] as never);
        const [box] = outlineBounds(transformer);
        // 25 px of geometry at this zoom, plus the 10 px stroke's 5 px on every side.
        expect(box.left).toBeCloseTo(50 - 5, 3);
        expect(box.top).toBeCloseTo(50 - 5, 3);
        expect(box.right - box.left).toBeCloseTo(25 + 10, 3);
        expect(box.bottom - box.top).toBeCloseTo(25 + 10, 3);
        transformer.destroy();
      });

      it("boxes a single group on the outer edge of its children's strokes", () => {
        for (const zoom of [0.5, 1, 2]) {
          const { mainLayer, stage, transformer } = createMockOrnateViewer();
          stage.scale({ x: zoom, y: zoom });
          const group = strokedGroup();
          mainLayer.add(group);
          transformer.setSelectedNodes([group] as never);
          expect(transformer.width(), `zoom ${zoom}`).toBeCloseTo(50 * zoom + 10, 3);
          expect(transformer.height(), `zoom ${zoom}`).toBeCloseTo(50 * zoom + 10, 3);
          expect(transformer.x(), `zoom ${zoom}`).toBeCloseTo(100 * zoom - 5, 3);
        }
      });

      it("reaches the furthest-out child on each side", () => {
        const { ornate, mainLayer } = createMockOrnateViewer();
        const transformer = new OrnateTransformer(ornate);
        mainLayer.add(transformer);
        const group = new Konva.Group({ id: "grp2", type: "GROUP", x: 100, y: 100 });
        group.add(
          new Konva.Rect({ width: 50, height: 50, stroke: "red", strokeWidth: 4 }),
          new Konva.Rect({
            x: 100,
            y: 20,
            width: 30,
            height: 30,
            stroke: "blue",
            strokeWidth: 20,
            strokeScaleEnabled: false,
          })
        );
        const other = rectWithType("other-group2", "RECT", { x: 500, y: 500 });
        mainLayer.add(group);
        mainLayer.add(other);
        transformer.setSelectedNodes([group, other] as never);
        const [box] = outlineBounds(transformer);
        expect(box.left).toBeCloseTo(100 - 2, 3); // thin child
        expect(box.right).toBeCloseTo(230 + 10, 3); // fat child
        expect(box.top).toBeCloseTo(100 - 2, 3);
        expect(box.bottom).toBeCloseTo(150 + 10, 3); // fat child
        transformer.destroy();
      });

      it("leaves a sheet exactly on its own rect", () => {
        const { ornate, mainLayer, stage } = createMockOrnateViewer();
        stage.scale({ x: 0.5, y: 0.5 });
        const transformer = new OrnateTransformer(ornate);
        mainLayer.add(transformer);
        const sheet = new Konva.Group({
          id: "sheet",
          type: "FILE_URL",
          name: "FILE_URL",
          x: 40,
          y: 60,
        });
        sheet.add(new Konva.Rect({ width: 300, height: 200, fill: "white" }));
        const other = rectWithType("other-sheet", "RECT", { x: 600, y: 600 });
        mainLayer.add(sheet);
        mainLayer.add(other);
        transformer.setSelectedNodes([sheet, other] as never);
        const [box] = outlineBounds(transformer);
        expect(box).toMatchObject({ left: 20, top: 30, right: 170, bottom: 130 });
        transformer.setSelectedNodes([sheet] as never);
        expect([transformer.x(), transformer.y()]).toEqual([20, 30]);
        expect([transformer.width(), transformer.height()]).toEqual([150, 100]);
        transformer.destroy();
      });
    });

    it("keeps Konva's single box for one node", () => {
      const { transformer, back } = setup("one");
      const { calls, context } = recordPath();
      back.sceneFunc()?.call(back, context, back);
      expect(calls).toContain("rect");
      transformer.destroy();
    });
  });

  it("drops attached nodes whose host is also selected", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const doc = new Konva.Group({ id: "doc-1", type: "FILE_URL" });
    const overlay = new Konva.Rect({ id: "ann-1", type: "RECT", parentFileId: "doc-1" });
    const standalone = new Konva.Rect({ id: "free-1", type: "RECT" });
    mainLayer.add(doc);
    mainLayer.add(overlay);
    mainLayer.add(standalone);

    transformer.setSelectedNodes([doc, overlay, standalone] as never);
    const selectedIds = transformer.nodes().map((n) => n.id());
    expect(selectedIds).toContain("doc-1");
    expect(selectedIds).toContain("free-1");
    expect(selectedIds).not.toContain("ann-1");

    // An overlay whose host is not selected is kept
    transformer.setSelectedNodes([overlay] as never);
    expect(transformer.nodes().map((n) => n.id())).toEqual(["ann-1"]);

    transformer.destroy();
  });

  it("captures cascade start on back rect dragstart so overlays move by the full distance", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const fileGroup = new Konva.Group({
      id: "file-drag-back",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 100,
      y: 100,
      width: 200,
      height: 150,
    });
    mainLayer.add(fileGroup);

    const overlay = new Konva.Rect({
      id: "overlay-drag-back",
      parentFileId: "file-drag-back",
      x: 120,
      y: 130,
      width: 20,
      height: 20,
    });
    mainLayer.add(overlay);

    transformer.setSelectedNodes([fileGroup as never]);
    const overlayStartX = overlay.x();
    const overlayStartY = overlay.y();

    const back = transformer.findOne(".back") as Konva.Shape;
    expect(back).toBeDefined();

    // In real Konva drag:
    // 1. back fires dragstart
    back.fire("dragstart");
    // 2. proxy moves the document by initial delta before firing document dragstart
    fileGroup.x(105);
    fileGroup.y(105);
    // 3. transformer dragstart fires
    transformer.fire("dragstart");
    // 4. document continues moving
    fileGroup.x(150);
    fileGroup.y(160);
    transformer.fire("dragmove");
    transformer.fire("dragend");

    // Overlay must have moved the full +50, +60
    expect(overlay.x()).toBe(overlayStartX + 50);
    expect(overlay.y()).toBe(overlayStartY + 60);

    transformer.destroy();
  });

  it("cascade handles multi-document drag and leaves frozen nodes in place", () => {
    const { ornate, mainLayer } = createMockOrnateViewer();
    const transformer = new OrnateTransformer(ornate);
    mainLayer.add(transformer);

    const doc1 = new Konva.Group({ id: "doc-1", type: "FILE_URL", x: 100, y: 100 });
    const ov1 = new Konva.Rect({ id: "ov-1", parentFileId: "doc-1", x: 110, y: 110 });
    const doc2 = new Konva.Group({ id: "doc-2", type: "FILE_URL", x: 300, y: 300 });
    const ov2 = new Konva.Rect({ id: "ov-2", parentFileId: "doc-2", x: 310, y: 310 });
    const frozen = new Konva.Rect({ id: "frozen-1", type: "RECT", locked: true, x: 50, y: 50 });

    mainLayer.add(doc1);
    mainLayer.add(ov1);
    mainLayer.add(doc2);
    mainLayer.add(ov2);
    mainLayer.add(frozen);

    transformer.setSelectedNodes([doc1, doc2, frozen] as never);

    const back = transformer.findOne(".back") as Konva.Shape;
    back.fire("dragstart");
    doc1.x(105);
    doc1.y(105);
    doc2.x(305);
    doc2.y(305);
    // Konva drags all selected nodes including frozen before transformer dragstart
    frozen.x(55);
    frozen.y(55);
    transformer.fire("dragstart");

    doc1.x(140);
    doc1.y(150);
    doc2.x(340);
    doc2.y(350);
    frozen.x(90);
    frozen.y(100);
    transformer.fire("dragmove");
    transformer.fire("dragend");

    expect(ov1.x()).toBe(110 + 40);
    expect(ov1.y()).toBe(110 + 50);
    expect(ov2.x()).toBe(310 + 40);
    expect(ov2.y()).toBe(310 + 50);
    expect(frozen.x()).toBe(50);
    expect(frozen.y()).toBe(50);
    expect(frozen.y()).toBe(50);

    transformer.destroy();
  });

  describe("thin selections", () => {
    /** Select `node` at `zoom` with the viewer's own transformer. */
    const selectAt = (node: Konva.Shape, zoom = 1) => {
      const { ornate, mainLayer, stage, transformer } = createMockOrnateViewer();
      stage.scale({ x: zoom, y: zoom });
      mainLayer.add(node);
      transformer.setSelectedNodes([node] as never);
      return { ornate, stage, transformer };
    };

    const visibleHandles = (transformer: Konva.Transformer) =>
      transformer.find("._anchor").filter((anchor) => anchor.visible());

    /** What a press at a screen point grabs: the topmost visible part of the transformer there. */
    const partAt = (transformer: Konva.Transformer, point: { x: number; y: number }) =>
      [...transformer.getChildren()].reverse().find((part) => {
        if (!part.visible()) return false;
        const box = part.getClientRect();
        return (
          point.x >= box.x &&
          point.x <= box.x + box.width &&
          point.y >= box.y &&
          point.y <= box.y + box.height
        );
      });

    /** A handle drag as Konva sees it: a press on the handle, window moves, a release. */
    const startHandleDrag = (transformer: Konva.Transformer, handle: string) => {
      const anchor = transformer.findOne(`.${handle}`) as Konva.Node;
      const stage = transformer.getStage() as Konva.Stage;
      const start = anchor.getAbsolutePosition();
      const pointer = { ...start };
      vi.spyOn(stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
      anchor.fire("mousedown", { evt: new MouseEvent("mousedown") });
      return {
        moveBy: (dx: number, dy: number) => {
          pointer.x = start.x + dx;
          pointer.y = start.y + dy;
          window.dispatchEvent(new MouseEvent("mousemove"));
        },
        release: () => window.dispatchEvent(new MouseEvent("mouseup")),
      };
    };

    it("keeps the handles on the edges of a normal-size selection", () => {
      const rect = rectWithType("big", "RECT", { x: 100, y: 100, width: 200, height: 100 });
      const { transformer } = selectAt(rect);
      expect(transformer.padding()).toBe(0);
      const topLeft = (transformer.findOne(".top-left") as Konva.Node).getClientRect();
      expect(topLeft.x + topLeft.width / 2).toBeCloseTo(100, 0);
      expect(topLeft.y + topLeft.height / 2).toBeCloseTo(100, 0);
    });

    /** Screen position of the top-left handle's centre: where the box's corner is. */
    const topLeftCorner = (transformer: Konva.Transformer) => {
      const box = (transformer.findOne(".top-left") as Konva.Node).getClientRect();
      return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    };

    const strokedRect = (strokeScaleEnabled: boolean) =>
      rectWithType("stroked", "RECT", {
        x: 100,
        y: 100,
        width: 800,
        height: 400,
        stroke: "red",
        strokeWidth: 4,
        strokeScaleEnabled,
      });

    it("puts the box on the outer edge of a stroke that keeps its screen width", () => {
      // The stroke is 4 px on screen at any zoom, so it reaches 2 px past the geometry's edge.
      for (const zoom of [0.25, 1, 2]) {
        const { transformer } = selectAt(strokedRect(false), zoom);
        const corner = topLeftCorner(transformer);
        expect(corner.x, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 1);
        expect(corner.y, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 1);
      }
    });

    it("keeps the box on the stroke's edge when the zoom changes after selecting", () => {
      const { stage, transformer } = selectAt(strokedRect(false));
      for (const zoom of [0.25, 2, 1]) {
        stage.scale({ x: zoom, y: zoom });
        expect(topLeftCorner(transformer).x, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 1);
        expect(transformer.width(), `zoom ${zoom}`).toBeCloseTo(800 * zoom + 4, 1);
      }
    });

    it("grows each side by that axis' own scale for an unevenly scaled node", () => {
      const rect = strokedRect(false);
      rect.scale({ x: 2, y: 0.5 });
      const { transformer } = selectAt(rect);
      expect(transformer.width()).toBeCloseTo(800 * 2 + 4, 1);
      expect(transformer.height()).toBeCloseTo(400 * 0.5 + 4, 1);
    });

    it("grows a stroke that scales with the shape by the scaled half-width", () => {
      for (const zoom of [0.25, 1, 2]) {
        const { transformer } = selectAt(strokedRect(true), zoom);
        expect(transformer.padding(), `zoom ${zoom}`).toBe(0);
        expect(topLeftCorner(transformer).x, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2 * zoom, 1);
        expect(transformer.width(), `zoom ${zoom}`).toBeCloseTo((800 + 4) * zoom, 1);
      }
    });

    it("moves the handles clear of a thin selection, so a press on its body grabs the box", () => {
      // The reported rectangle: 328 x 8 units, about 204 x 5 px on screen.
      const rect = rectWithType("thin", "RECT", { x: 100, y: 100, width: 328, height: 8 });
      const { transformer } = selectAt(rect, 0.62);
      expect(transformer.padding()).toBeGreaterThan(0);
      const body = rect.getClientRect();
      for (const handle of visibleHandles(transformer)) {
        expect(Konva.Util.haveIntersection(handle.getClientRect(), body), handle.name()).toBe(
          false
        );
      }
      const midY = body.y + body.height / 2;
      for (const x of [body.x + 1, body.x + body.width / 2, body.x + body.width - 1]) {
        expect(partAt(transformer, { x, y: midY })?.name()).toBe("back");
      }
      expect((transformer.findOne(".back") as Konva.Shape).draggable()).toBe(true);
    });

    it("recomputes when the zoom changes", () => {
      const rect = rectWithType("zoomed", "RECT", { width: 400, height: 40 });
      const { stage, transformer } = selectAt(rect);
      expect(transformer.padding()).toBe(0);
      stage.scale({ x: 0.25, y: 0.25 });
      expect(transformer.padding()).toBeGreaterThan(0);
      stage.scale({ x: 1, y: 1 });
      expect(transformer.padding()).toBe(0);
    });

    it("lets an end handle of a thin selection resize it along its length", () => {
      const rect = rectWithType("ends", "RECT", { x: 100, y: 100, width: 328, height: 8 });
      const { transformer } = selectAt(rect, 0.62);
      const drag = startHandleDrag(transformer, "middle-right");
      drag.moveBy(62, 0);
      drag.release();
      expect(rect.x()).toBeCloseTo(100, 5);
      expect(rect.width() * rect.scaleX()).toBeCloseTo(428, 0);
      expect(rect.height() * rect.scaleY()).toBeCloseTo(8, 5);
    });

    it("keeps the handles still during a resize and refits them when it ends", () => {
      const rect = rectWithType("grow", "RECT", { x: 100, y: 100, width: 328, height: 8 });
      const { transformer } = selectAt(rect, 0.62);
      const padding = transformer.padding();
      expect(padding).toBeGreaterThan(0);
      const drag = startHandleDrag(transformer, "bottom-center");
      drag.moveBy(0, 62);
      expect(rect.height() * rect.scaleY()).toBeCloseTo(108, 0);
      expect(transformer.padding()).toBe(padding);
      drag.release();
      expect(transformer.padding()).toBe(0);
    });

    it("keeps the handles on the edges of ordinary one-line text", () => {
      const line = new Konva.Text({
        id: "line-text",
        type: "TEXT",
        text: "Pump P-101",
        fontSize: 18,
        width: 200,
      });
      expect(selectAt(line, 1).transformer.padding()).toBe(0);
      const small = new Konva.Text({
        id: "small-text",
        type: "TEXT",
        text: "Tag",
        fontSize: 12,
        width: 120,
      });
      expect(selectAt(small, 1).transformer.padding()).toBe(0);
    });

    it("still moves the handles clear of text that is too narrow for them", () => {
      const narrow = new Konva.Text({
        id: "narrow-text",
        type: "TEXT",
        text: "Pump",
        fontSize: 18,
        width: 12,
      });
      expect(selectAt(narrow, 1).transformer.padding()).toBeGreaterThan(0);
    });

    it("leaves a selection without handles (locked or view only) as it was", () => {
      const locked = rectWithType("locked-thin", "RECT", { width: 328, height: 8, locked: true });
      expect(selectAt(locked, 0.62).transformer.padding()).toBe(0);
      const { ornate, mainLayer, transformer } = createMockOrnateViewer();
      ornate.readOnly = true;
      const viewOnly = rectWithType("ro-thin", "RECT", { width: 328, height: 8 });
      mainLayer.add(viewOnly);
      transformer.setSelectedNodes([viewOnly] as never);
      expect(transformer.padding()).toBe(0);
    });
  });

  describe("a gesture whose handler throws", () => {
    const documentWithOverlay = () => {
      const { ornate, mainLayer, emitSaveEvent } = createMockOrnateViewer();
      const transformer = new OrnateTransformer(ornate);
      mainLayer.add(transformer);
      const doc = new Konva.Group({ id: "doc-g", type: "FILE_URL", name: "FILE_URL", x: 100 });
      const overlay = new Konva.Rect({ id: "ov-g", parentFileId: "doc-g", x: 120, y: 10 });
      mainLayer.add(doc, overlay);
      transformer.setSelectedNodes([doc as never]);
      return { transformer, doc, overlay, emitSaveEvent };
    };

    it("starts the next drag clean when capturing the gesture failed", () => {
      const { transformer, doc, overlay } = documentWithOverlay();
      vi.spyOn(doc, "scaleX").mockImplementationOnce(() => {
        throw new Error("boom");
      });
      expect(() => transformer.fire("dragstart")).toThrow("boom");

      transformer.fire("dragstart");
      doc.x(150);
      transformer.fire("dragmove");
      transformer.fire("dragend");
      expect(overlay.x()).toBe(170);
      transformer.destroy();
    });

    it("still ends the gesture and records the move when the drop fails", () => {
      const { transformer, doc, overlay, emitSaveEvent } = documentWithOverlay();
      transformer.fire("dragstart");
      doc.x(150);
      vi.spyOn(doc, "id").mockImplementationOnce(() => {
        throw new Error("boom");
      });
      expect(() => transformer.fire("dragend")).toThrow("boom");
      expect(emitSaveEvent).toHaveBeenCalledWith({ history: "Move" });

      // A new gesture measures from where the document is now.
      transformer.fire("dragstart");
      doc.x(160);
      transformer.fire("dragmove");
      expect(overlay.x()).toBe(130);
      transformer.destroy();
    });

    it("still ends the gesture and records the resize when the drop fails", () => {
      const { transformer, doc, emitSaveEvent } = documentWithOverlay();
      transformer.fire("transformstart");
      vi.spyOn(doc, "id").mockImplementationOnce(() => {
        throw new Error("boom");
      });
      expect(() => transformer.fire("transformend")).toThrow("boom");
      expect(emitSaveEvent).toHaveBeenCalledWith({ history: "Resize" });
      transformer.destroy();
    });
  });

  describe("resizing a shape whose outline keeps its screen width", () => {
    const EPS = 1e-6;

    const setup = (
      zoom: number,
      shape: Konva.Shape | Konva.Group,
      config: Partial<Konva.TransformerConfig> = {}
    ) => {
      const { ornate, mainLayer, stage, transformer } = createMockOrnateViewer();
      stage.scale({ x: zoom, y: zoom });
      transformer.setAttrs(config);
      mainLayer.add(shape);
      transformer.setSelectedNodes([shape] as never);
      return { stage, transformer, ornate };
    };

    const outlinedRect = (extra: Record<string, unknown> = {}) =>
      rectWithType("o", "RECT", {
        x: 100,
        y: 80,
        width: 200,
        height: 120,
        stroke: "red",
        strokeWidth: 3,
        strokeScaleEnabled: false,
        ...extra,
      });

    /** One real handle drag: press, move the pointer by (dx, dy), release. */
    const drag = (transformer: OrnateTransformer, handle: string, dx: number, dy: number) => {
      const anchor = transformer.findOne(`.${handle}`) as Konva.Node;
      const stage = transformer.getStage() as Konva.Stage;
      const start = anchor.getAbsolutePosition();
      const pointer = { ...start };
      const spy = vi.spyOn(stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
      anchor.fire("mousedown", { evt: new MouseEvent("mousedown") });
      pointer.x = start.x + dx;
      pointer.y = start.y + dy;
      window.dispatchEvent(new MouseEvent("mousemove"));
      window.dispatchEvent(new MouseEvent("mouseup"));
      spy.mockRestore();
      return start;
    };

    const handleAt = (transformer: Konva.Transformer, name: string) =>
      (transformer.findOne(`.${name}`) as Konva.Node).getAbsolutePosition();
    const corner = (node: Konva.Node, x: number, y: number) =>
      node.getAbsoluteTransform().point({ x, y });
    const expectPoint = (actual: Point, expected: Point, eps = EPS) => {
      expect(actual.x).toBeCloseTo(expected.x, -Math.log10(eps));
      expect(actual.y).toBeCloseTo(expected.y, -Math.log10(eps));
    };

    it("keeps the top-left of the geometry fixed on a bottom-right drag, at any zoom", () => {
      for (const zoom of [0.25, 1, 4]) {
        const rect = outlinedRect();
        const { transformer } = setup(zoom, rect, { keepRatio: false });
        const fixed = corner(rect, 0, 0);
        const paintedTopLeft = handleAt(transformer, "top-left");
        const start = handleAt(transformer, "bottom-right");
        drag(transformer, "bottom-right", 37, 23);
        expectPoint(corner(rect, 0, 0), fixed);
        expectPoint(handleAt(transformer, "top-left"), paintedTopLeft);
        expectPoint(handleAt(transformer, "bottom-right"), { x: start.x + 37, y: start.y + 23 });
        transformer.destroy();
      }
    });

    it("keeps the bottom-right fixed on a top-left drag", () => {
      const rect = outlinedRect();
      const { transformer } = setup(1, rect, { keepRatio: false });
      const fixed = corner(rect, 200, 120);
      const start = handleAt(transformer, "top-left");
      drag(transformer, "top-left", -25, -15);
      expectPoint(corner(rect, 200, 120), fixed);
      expectPoint(handleAt(transformer, "top-left"), { x: start.x - 25, y: start.y - 15 });
      transformer.destroy();
    });

    it("keeps the left edge and the height on a middle-right drag", () => {
      const rect = outlinedRect();
      const { transformer } = setup(1, rect);
      const left = corner(rect, 0, 0);
      const height = rect.height() * rect.scaleY();
      const start = handleAt(transformer, "middle-right");
      drag(transformer, "middle-right", 60, 0);
      expectPoint(corner(rect, 0, 0), left);
      expect(rect.height() * rect.scaleY()).toBeCloseTo(height, 6);
      expectPoint(handleAt(transformer, "middle-right"), { x: start.x + 60, y: start.y });
      transformer.destroy();
    });

    it("keeps the opposite corner fixed when the box is rotated 30 degrees", () => {
      const rect = outlinedRect({ rotation: 30 });
      const { transformer } = setup(1, rect, { keepRatio: false });
      transformer.rotation(30);
      transformer.forceUpdate();
      const fixed = corner(rect, 0, 0);
      const paintedTopLeft = handleAt(transformer, "top-left");
      const along = { x: Math.cos(Math.PI / 6) * 30, y: Math.sin(Math.PI / 6) * 30 };
      const start = handleAt(transformer, "bottom-right");
      drag(transformer, "bottom-right", along.x, along.y);
      expectPoint(corner(rect, 0, 0), fixed);
      expectPoint(handleAt(transformer, "top-left"), paintedTopLeft);
      expectPoint(handleAt(transformer, "bottom-right"), {
        x: start.x + along.x,
        y: start.y + along.y,
      });
      transformer.destroy();
    });

    it("lets the box flip past the opposite edge with the painted box where it was dragged", () => {
      const rect = outlinedRect();
      const { transformer } = setup(1, rect, { keepRatio: false });
      const paintedTopLeft = handleAt(transformer, "top-left");
      drag(transformer, "bottom-right", -230, 10);
      // 203 px wide painted box dragged 230 px left: flipped, 27 px beyond the fixed edge.
      const right = handleAt(transformer, "top-right");
      const left = handleAt(transformer, "top-left");
      expect(Math.max(left.x, right.x)).toBeCloseTo(paintedTopLeft.x, 6);
      expect(Math.min(left.x, right.x)).toBeCloseTo(paintedTopLeft.x - 27, 6);
      transformer.destroy();
    });

    it("keeps the aspect ratio of the painted box on a corner drag, with the corner fixed", () => {
      const rect = outlinedRect();
      const { transformer } = setup(1, rect, { keepRatio: true });
      const fixed = corner(rect, 0, 0);
      const before = transformer.width() / transformer.height();
      drag(transformer, "bottom-right", 50, 5);
      expectPoint(corner(rect, 0, 0), fixed);
      expect(transformer.width() / transformer.height()).toBeCloseTo(before, 6);
      expect(transformer.width()).toBeGreaterThan(203);
      transformer.destroy();
    });

    it("behaves like stock Konva for a rect whose outline scales with it", () => {
      const run = (Transformer: new (...args: never[]) => Konva.Transformer) => {
        const { mainLayer, stage } = createMockOrnateViewer();
        stage.scale({ x: 2, y: 2 });
        const rect = outlinedRect({ strokeScaleEnabled: true });
        mainLayer.add(rect);
        const transformer = new Transformer();
        mainLayer.add(transformer);
        transformer.nodes([rect]);
        transformer.keepRatio(false);
        const anchor = transformer.findOne(".bottom-right") as Konva.Node;
        const start = anchor.getAbsolutePosition();
        const pointer = { ...start };
        vi.spyOn(stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
        anchor.fire("mousedown", { evt: new MouseEvent("mousedown") });
        pointer.x += 41;
        pointer.y += 17;
        window.dispatchEvent(new MouseEvent("mousemove"));
        window.dispatchEvent(new MouseEvent("mouseup"));
        vi.restoreAllMocks();
        return rect.getAttrs();
      };
      const ours = run(OrnateTransformer as never);
      const stock = run(Konva.Transformer);
      for (const key of ["x", "y", "scaleX", "scaleY", "rotation"]) {
        expect(ours[key], key).toBeCloseTo(stock[key], 6);
      }
    });

    it("keeps a group of fixed-width outlines from drifting", () => {
      const group = new Konva.Group({ id: "g", type: "GROUP", x: 50, y: 60 });
      group.add(
        new Konva.Rect({
          width: 100,
          height: 80,
          stroke: "red",
          strokeWidth: 4,
          strokeScaleEnabled: false,
        }),
        new Konva.Rect({
          x: 150,
          y: 40,
          width: 60,
          height: 90,
          stroke: "blue",
          strokeWidth: 2,
          strokeScaleEnabled: false,
        })
      );
      const { transformer } = setup(2, group, { keepRatio: false });
      const fixed = corner(group, 0, 0);
      const paintedTopLeft = handleAt(transformer, "top-left");
      const start = handleAt(transformer, "bottom-right");
      drag(transformer, "bottom-right", 45, 30);
      expectPoint(corner(group, 0, 0), fixed);
      expectPoint(handleAt(transformer, "top-left"), paintedTopLeft);
      expectPoint(handleAt(transformer, "bottom-right"), { x: start.x + 45, y: start.y + 30 });
      transformer.destroy();
    });

    it("resizes text and a sheet exactly as the Konva default does", () => {
      const make = (kind: "text" | "sheet") =>
        kind === "text"
          ? new Konva.Text({ id: "t", type: "TEXT", x: 40, y: 50, text: "Pump", fontSize: 20 })
          : new Konva.Rect({ id: "s", type: "SHEET", x: 40, y: 50, width: 300, height: 200 });
      for (const kind of ["text", "sheet"] as const) {
        const run = (useOurs: boolean) => {
          const { mainLayer, stage } = createMockOrnateViewer();
          stage.scale({ x: 0.5, y: 0.5 });
          const node = make(kind);
          mainLayer.add(node);
          const transformer = useOurs ? new OrnateTransformer() : new Konva.Transformer();
          mainLayer.add(transformer);
          transformer.nodes([node]);
          transformer.keepRatio(false);
          const anchor = transformer.findOne(".bottom-right") as Konva.Node;
          const start = anchor.getAbsolutePosition();
          const pointer = { ...start };
          vi.spyOn(stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
          anchor.fire("mousedown", { evt: new MouseEvent("mousedown") });
          pointer.x += 33;
          pointer.y += 21;
          window.dispatchEvent(new MouseEvent("mousemove"));
          window.dispatchEvent(new MouseEvent("mouseup"));
          vi.restoreAllMocks();
          const { x, y, scaleX, scaleY } = node.getAttrs();
          return { x: x ?? 0, y: y ?? 0, scaleX: scaleX ?? 1, scaleY: scaleY ?? 1 };
        };
        const ours = run(true);
        const stock = run(false);
        expect(ours.x).toBeCloseTo(stock.x, 9);
        expect(ours.y).toBeCloseTo(stock.y, 9);
        // A text turns its scale into a font size on every resize, in both transformers' own way.
        if (kind === "sheet") {
          expect(ours.scaleX).toBeCloseTo(stock.scaleX, 9);
          expect(ours.scaleY).toBeCloseTo(stock.scaleY, 9);
        }
      }
    });

    it("adds no drift over ten resizes in a row", () => {
      const rect = outlinedRect();
      const { transformer } = setup(0.62, rect, { keepRatio: false });
      const fixed = corner(rect, 0, 0);
      for (let i = 0; i < 10; i++) {
        drag(transformer, "bottom-right", i % 2 === 0 ? 25 : -9, i % 2 === 0 ? 14 : -6);
      }
      expectPoint(corner(rect, 0, 0), fixed);
      transformer.destroy();
    });

    it("hands boundBoxFunc the painted box, not the scalable one", () => {
      const rect = outlinedRect();
      const seen: Array<{ old: number; next: number }> = [];
      const { transformer } = setup(1, rect, {
        keepRatio: false,
        boundBoxFunc: (
          oldBox: { width: number },
          newBox: { width: number; x: number; y: number; height: number; rotation: number }
        ) => {
          seen.push({ old: oldBox.width, next: newBox.width });
          return newBox;
        },
      });
      drag(transformer, "bottom-right", 20, 0);
      expect(seen.at(-1)?.old).toBeCloseTo(203, 6);
      expect(seen.at(-1)?.next).toBeCloseTo(223, 6);
      expect(transformer.boundBoxFunc()).toBeTypeOf("function");
      transformer.destroy();
    });
  });
});
