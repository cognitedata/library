/**
 * REGRESSION: (1) a rectangle linked to a time series showed the asset's magenta wash when
 * selected; (2) the box drawn around text linked to an asset got no wash at all (Cmd+A, click or
 * hover), while asset rectangles did.
 *
 * LOCK: the selection and hover wash follows the link: magenta for asset annotations (boxes,
 * asset-linked drawings and asset-linked text), navy for drawings linked to a time series, none for
 * chips and time-series-linked text. Text keeps its own style: the wash is a transient attr drawn
 * inside the annotation box, under the glyphs. A wash or the selected flag is never exported,
 * saved, restored by undo or recorded as a history step, and old saves that carry one load clean.
 */
import { applyRuleOutputToShape } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import {
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_HOVER_FILL,
  setDiagramAnnotationSelection,
} from "@/Blueprint/utils/annotation-canvas";
import {
  TIME_SERIES_CHIP_COLOR,
  TIME_SERIES_HOVER_FILL,
  isSelectionWash,
  selectionWashFor,
} from "@/Blueprint/utils/annotation-targets";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import { paintTsShapeUnderRuleTint } from "@/Blueprint/utils/canvas-rule-apply";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { CogniteOrnate } from "@/ornate/ornate";
import { SELECTION_RUNTIME_ATTRS } from "@/ornate/runtime-attrs";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { Rect } from "@/ornate/shapes/rect/rect";
import { Text } from "@/ornate/shapes/text/text";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Color from "color";
import type Konva from "konva";
import type { Node } from "konva/lib/Node";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const MAGENTA = "rgba(212, 108, 227, 0.25)";
const NAVY = "rgba(26, 26, 46, 0.2)";
const blueprint = { ruleGroups: [] };

const rectAttrs = (id: string, x: number) => ({
  id,
  x,
  y: 10,
  width: 60,
  height: 30,
  fill: "rgba(247, 196, 49, 0.5)",
  stroke: "black",
  strokeWidth: 4,
  userGenerated: true,
  name: "drawing",
});
const textAttrs = (id: string, x: number) => ({
  id,
  type: "TEXT" as const,
  name: "drawing",
  userGenerated: true,
  text: "Pressure",
  fontSize: 18,
  fill: "green",
  width: 64,
  height: 24,
  x,
  y: 60,
});

describe("selection and hover wash follows the link", () => {
  let ornate: CogniteOrnate;
  let assetRect: Konva.Node;
  let tsRect: Konva.Node;
  let chip: Konva.Node;
  let assetText: Konva.Node;
  let tsText: Konva.Node;
  let all: Konva.Node[];

  const select = (...nodes: Konva.Node[]) =>
    ornate.transformer.setSelectedNodes(nodes as Node<OrnateShapeConfig>[]);
  /** The wash a node shows: text carries it as a transient attr, rectangles on their fill. */
  const washOf = (node: Konva.Node): string | undefined => {
    if (node.attrs.type === "TEXT") return node.attrs._selectionWash;
    const fill = node.attrs.fill;
    return fill === MAGENTA || fill === NAVY ? fill : undefined;
  };
  const washes = () => all.map(washOf);
  const nothingWashed = () => expect(washes()).toEqual(all.map(() => undefined));
  /** A wash shows on exactly the selected shapes that take one. */
  const washMatchesSelection = () => {
    const selected = new Set(ornate.transformer.nodes());
    for (const node of all) {
      expect(washOf(node) !== undefined).toBe(selected.has(node) && !!selectionWashFor(node.attrs));
    }
  };
  const commit = () => ornate.history.commit("probe");

  beforeEach(() => {
    mountOrnateContainer("text-wash");
    ornate = new CogniteOrnate({ container: "#text-wash" });
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => ({}),
        updateShapeRuleGroups: () => {},
      })
    );
    const shapes = [
      new Rect(rectAttrs("asset-rect", 0)),
      new Rect(rectAttrs("ts-rect", 100)),
      new Rect({ ...rectAttrs("chip", 200), coreTimeseriesExternalId: "chip-ts" }),
      new Text(textAttrs("asset-text", 0)),
      new Text(textAttrs("ts-text", 100)),
    ];
    ornate.addShape(shapes);
    [assetRect, tsRect, chip, assetText, tsText] = shapes.map((s) => s.shape);
    all = [assetRect, tsRect, chip, assetText, tsText];
    linkShapes([assetRect, assetText], { kind: "asset", externalId: "A-1" }, blueprint);
    linkShapes([tsRect, tsText], { kind: "timeseries", externalId: "T-1" }, blueprint);
    ornate.history.rebase();
    // What BlueprintPage does: every selection change goes through the transformer.
    ornate.transformer.on("nodes-update", () =>
      setDiagramAnnotationSelection(ornate.stage, ornate.transformer.nodes())
    );
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  it("selecting colours by link: a click, Cmd+A or a marquee all go through the transformer", () => {
    select(tsRect);
    expect(washes()).toEqual([undefined, NAVY, undefined, undefined, undefined]);
    select(assetRect);
    expect(washes()).toEqual([MAGENTA, undefined, undefined, undefined, undefined]);
    select(assetText);
    expect(washes()).toEqual([undefined, undefined, undefined, MAGENTA, undefined]);

    select(...all);
    expect(washes()).toEqual([MAGENTA, NAVY, undefined, MAGENTA, undefined]);
    select(tsRect, tsText, assetText);
    expect(washes()).toEqual([undefined, NAVY, undefined, MAGENTA, undefined]);

    select();
    nothingWashed();
    expect(all.map((n) => n.attrs._diagramAnnotationSelected ?? false)).toEqual(
      all.map(() => false)
    );
  });

  it("hovering colours by link and a deselect or mouse leave clears it", () => {
    for (const [node, wash] of [
      [assetRect, MAGENTA],
      [tsRect, NAVY],
      [assetText, MAGENTA],
      [chip, undefined],
      [tsText, undefined],
    ] as const) {
      node.fire("mouseenter");
      expect(washOf(node)).toBe(wash);
      node.fire("mouseleave");
      expect(washOf(node)).toBeUndefined();
    }
    nothingWashed();

    select(assetText, tsRect);
    assetText.fire("mouseenter");
    assetText.fire("mouseleave");
    tsRect.fire("mouseleave");
    expect(washOf(assetText)).toBe(MAGENTA);
    expect(washOf(tsRect)).toBe(NAVY);
    select();
    nothingWashed();
  });

  it("text draws the wash inside its annotation box, over its background and under the glyphs", () => {
    assetText.setAttr("textBackground", "blue");
    const ctx = ornate.layers.main.getContext()._context;
    const painted: unknown[] = [];
    vi.spyOn(ctx, "fill").mockImplementation(() => {
      painted.push(ctx.fillStyle);
    });
    vi.spyOn(ctx, "fillText").mockImplementation(() => {
      painted.push("glyphs");
    });
    const draw = () => {
      painted.length = 0;
      ornate.layers.main.drawScene();
      return painted.slice();
    };

    expect(draw()).not.toContain(MAGENTA);
    select(assetText);
    const drawn = draw();
    expect(drawn).toContain(MAGENTA);
    expect(drawn.indexOf("blue")).toBeLessThan(drawn.indexOf(MAGENTA));
    expect(drawn.indexOf(MAGENTA)).toBeLessThan(drawn.indexOf("glyphs"));
    select(tsText);
    expect(draw()).not.toContain(MAGENTA);
    expect(draw()).not.toContain(NAVY);
    select();
    expect(draw()).not.toContain(MAGENTA);
  });

  it("never puts a wash or the selected flag in an export, a save payload or a history step", () => {
    // Selecting makes shapes draggable, which is not what this test is about.
    const exportedJson = () => JSON.stringify(ornate.export()).replaceAll(',"draggable":true', "");
    const before = exportedJson();
    for (const node of all) node.fire("mouseenter");
    select(...all);
    expect(washes()).not.toEqual(all.map(() => undefined));
    const exported = exportedJson();
    expect(exported).toBe(before);
    for (const attr of [...SELECTION_RUNTIME_ATTRS, MAGENTA, NAVY]) {
      expect(exported).not.toContain(attr);
    }
    expect(commit()).toBe(false);
    expect(ornate.history.size.undo).toBe(0);
    select();
    expect(commit()).toBe(false);
  });

  it("strips a wash even from a diagram box that wears no look", () => {
    const box = new Rect({
      ...rectAttrs("ann-1-shape-file-1", 300),
      userGenerated: false,
      parentFileId: "file-1",
      coreAssetExternalId: "A-9",
      fill: ANNOTATION_DEFAULT_FILL,
    }).shape;
    ornate.layers.main.add(box);
    select(box);
    expect(box.attrs.fill).toBe(MAGENTA);
    const [saved] = ornate.exportNodes([box]);
    expect(saved.attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
    for (const attr of SELECTION_RUNTIME_ATTRS) expect(JSON.stringify(saved)).not.toContain(attr);
    expect(box.attrs.fill).toBe(MAGENTA);
  });

  it("undo after selecting never leaves a wash on an unselected shape", () => {
    select(tsRect, assetText, assetRect);
    tsRect.x(150);
    assetText.x(40);
    assetRect.x(20);
    ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
    expect(ornate.history.size.undo).toBe(1);

    select();
    ornate.history.undo();
    expect(tsRect.x()).toBe(100);
    washMatchesSelection();
    select(chip);
    nothingWashed();
    expect(tsRect.attrs.fill).not.toBe(NAVY);
    ornate.history.redo();
    washMatchesSelection();
    select();
    nothingWashed();

    // Deleting selected shapes and undoing brings them back without a wash.
    select(tsRect, assetText, assetRect);
    for (const node of [tsRect, assetText, assetRect]) node.destroy();
    ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });
    ornate.history.undo();
    select();
    const restored = ornate.layers.main.find(".drawing");
    expect(restored).toHaveLength(5);
    for (const node of restored) {
      expect(isSelectionWash(node.attrs.fill)).toBe(false);
      for (const attr of SELECTION_RUNTIME_ATTRS) expect(node.attrs[attr]).toBeUndefined();
    }
  });

  it("swaps the colour when a selected shape is relinked, and drops it on unlink", () => {
    select(assetRect, assetText);
    linkShapes([assetRect, assetText], { kind: "timeseries", externalId: "T-2" }, blueprint);
    // The Inspector selects the shape again after a link.
    setDiagramAnnotationSelection(ornate.stage, ornate.transformer.nodes());
    expect(washOf(assetRect)).toBe(NAVY);
    expect(washOf(assetText)).toBeUndefined();

    linkShapes([assetRect, assetText], { kind: "asset", externalId: "A-2" }, blueprint);
    setDiagramAnnotationSelection(ornate.stage, ornate.transformer.nodes());
    expect(washOf(assetRect)).toBe(MAGENTA);
    expect(washOf(assetText)).toBe(MAGENTA);

    unlinkShapes([assetRect, assetText], blueprint);
    setDiagramAnnotationSelection(ornate.stage, ornate.transformer.nodes());
    expect(washOf(assetRect)).toBeUndefined();
    expect(washOf(assetText)).toBeUndefined();
  });

  it("loads old saves clean: a wash fill or a selected flag in saved data is dropped", () => {
    const frozen = Object.freeze({
      className: "Rect",
      attrs: Object.freeze({
        ...rectAttrs("old-ts-rect", 400),
        type: "RECT",
        manualLink: "timeseries",
        coreTimeseriesExternalId: "T-old",
        fill: MAGENTA,
        _diagramAnnotationSelected: true,
        _diagramAnnotationHoverRestoreFill: "transparent",
      }),
    });
    const oldText = {
      className: "Text",
      attrs: {
        ...textAttrs("old-text", 400),
        coreAssetExternalId: "A-old",
        _selectionWash: MAGENTA,
        _diagramAnnotationSelected: true,
      },
    };
    ornate.import([frozen, oldText] as never);
    const rect = ornate.layers.main.findOne("#old-ts-rect") as Konva.Node;
    const text = ornate.layers.main.findOne("#old-text") as Konva.Node;
    expect(isSelectionWash(rect.attrs.fill)).toBe(false);
    for (const node of [rect, text]) {
      for (const attr of SELECTION_RUNTIME_ATTRS) expect(node.attrs[attr]).toBeUndefined();
    }
    expect(ornate.exportNodes([rect, text])).toBeDefined();
  });

  describe("under a rule paint", () => {
    /** Whether the box of a text is washed on screen: attr set and magenta drawn. */
    const textWashDrawn = () => {
      const ctx = ornate.layers.main.getContext()._context;
      let seen = false;
      const spy = vi.spyOn(ctx, "fill").mockImplementation(() => {
        if (ctx.fillStyle === MAGENTA) seen = true;
      });
      ornate.layers.main.drawScene();
      spy.mockRestore();
      return seen;
    };

    it("an asset rectangle and asset text both show no wash while a rule paints them", () => {
      applyRuleOutputToShape(assetRect, "asset-rect", [{ id: "g", fill: "#cc0000" }], {});
      applyRuleOutputToShape(assetText, "asset-text", [{ id: "g", fill: "#cc0000" }], {});
      select(assetRect, assetText);
      expect(assetRect.attrs.fill).not.toBe(MAGENTA);
      expect(textWashDrawn()).toBe(false);

      // The rule lets go: both show the wash again once the selection is read again.
      applyRuleOutputToShape(assetRect, "asset-rect", [], {});
      applyRuleOutputToShape(assetText, "asset-text", [], {});
      select(assetRect, assetText);
      expect(assetRect.attrs.fill).toBe(MAGENTA);
      expect(textWashDrawn()).toBe(true);
    });

    it("a selected time series rectangle keeps its wash when the paint is given back", () => {
      select(tsRect);
      paintTsShapeUnderRuleTint(tsRect, true);
      expect(tsRect.attrs.fill).not.toBe(NAVY);
      paintTsShapeUnderRuleTint(tsRect, false);
      expect(tsRect.attrs.fill).toBe(NAVY);
      select();
      expect(tsRect.attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
    });
  });

  it("the washes are told apart and the shared constants line up", () => {
    expect(ANNOTATION_HOVER_FILL).toBe(MAGENTA);
    expect(TIME_SERIES_HOVER_FILL).toBe(NAVY);
    // The navy wash is the chip colour at a light alpha.
    expect(Color(NAVY).rgb().array().slice(0, 3)).toEqual(
      Color(TIME_SERIES_CHIP_COLOR).rgb().array()
    );
    expect(isSelectionWash(MAGENTA)).toBe(true);
    expect(isSelectionWash(NAVY)).toBe(true);
    expect(isSelectionWash(ANNOTATION_DEFAULT_FILL)).toBe(false);
    expect(isSelectionWash(undefined)).toBe(false);
    expect(selectionWashFor(chip.attrs)).toBeUndefined();
    expect(selectionWashFor(tsText.attrs)).toBeUndefined();
    expect(selectionWashFor(tsRect.attrs)).toBe(NAVY);
    expect(selectionWashFor(assetRect.attrs)).toBe(MAGENTA);
    expect(selectionWashFor(assetText.attrs)).toBe(MAGENTA);
  });
});
