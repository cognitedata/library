/**
 * REGRESSION: the linked look is runtime only, and diagram boxes save what they always saved.
 *
 * LOCK: exports (saves, history snapshots, clipboard) write a linked drawing's saved style, never
 * its look; a diagram box exports byte-for-byte what `exportNodes` wrote before linked looks; shapes
 * linked before links were marked get the look on load without being rewritten; paste and
 * undo/redo bring the look back; link and unlink are one undo step each, rule groups included.
 */
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { applyRuleOutputToShape } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  ANNOTATION_HOVER_FILL,
  configureDefaultDiagramAnnotationMarker,
  restyleLegacyDiagramAnnotationMarkersOnStage,
  setDiagramAnnotationSelection,
  stampAnnotationLinkAttrs,
} from "@/Blueprint/utils/annotation-canvas";
import {
  createBlueprintHistoryAdapter,
  recordWithShapeRuleGroups,
} from "@/Blueprint/utils/canvas-history-adapter";
import { inheritDiagramAnnotationShapeRuleGroups } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { resolveExplicitRuleGroupIdsForShape } from "@/Blueprint/utils/relation-badge-from-cache";
import { applyRuleScope } from "@/Blueprint/utils/rule-targeting";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { CogniteOrnate, type OrnateFileAnnotation, type OrnateShapeObject } from "@/ornate";
import { clearClipboard, copyNodes, pasteClipboard } from "@/ornate/actions/clipboard";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { SELECTION_RUNTIME_ATTRS } from "@/ornate/runtime-attrs";
import { Rect } from "@/ornate/shapes";
import { lookNameOf } from "@/ornate/utils/shape-look";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

const ruleGroups = [
  makeRuleGroup({ id: "rg-sheet", tags: [] }),
  makeRuleGroup({ id: "rg-pump", tags: ["pump-1"] }),
];
const pumpLink = { kind: "asset" as const, externalId: "pump-1", space: "sp", name: "Pump 1" };
const firing: RuleOutput[] = [{ id: "rg-pump", fill: "rgba(239, 68, 68, 0.5)" }];

/**
 * `CogniteOrnate.exportNodes` for one node as it was before linked looks (see git history), so a
 * diagram box can be checked to save exactly the same bytes.
 */
function exportedBeforeLinkedLooks(node: Konva.Node): ReturnType<Konva.Node["toObject"]> {
  const object = node.toObject();
  if (object.attrs?._originalAttrs) {
    const orig = object.attrs._originalAttrs;
    const { _originalAttrs: _dropOrig, expression: _dropExpr, ...persistable } = object.attrs;
    object.attrs = {
      ...persistable,
      fill: orig.fill,
      stroke: orig.stroke,
      strokeWidth: orig.strokeWidth,
      text: orig.text,
    };
  }
  if (object.attrs && "visible" in object.attrs) {
    const { visible: _drop, ...rest } = object.attrs;
    object.attrs = rest;
  }
  // The one change since: the wash's runtime attrs no longer leak into an export.
  for (const key of SELECTION_RUNTIME_ATTRS) delete object.attrs?.[key];
  return object;
}

function diagramBox(id = "ann-1-shape-file-1") {
  const annotation: OrnateFileAnnotation = {
    id: "ann-1",
    resourceType: "asset",
    x: 0,
    y: 0,
    width: 40,
    height: 20,
    metadata: { assetExternalId: "pump-1", assetSpace: "sp", text: "Pump 1" },
  };
  const box = new Rect({
    id,
    x: 10,
    y: 10,
    width: 40,
    height: 20,
    fill: ANNOTATION_DEFAULT_FILL,
    stroke: ANNOTATION_DEFAULT_STROKE,
    strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
    cornerRadius: ANNOTATION_DEFAULT_CORNER_RADIUS,
    userGenerated: true,
    name: "drawing",
  });
  stampAnnotationLinkAttrs(box.shape, annotation);
  box.shape.setAttr("parentFileId", "file-1");
  box.shape.setAttr("pageNumber", 1);
  configureDefaultDiagramAnnotationMarker(box.shape, undefined, annotation);
  return box;
}

const drawnRect = (id = "drawn-1") =>
  new Rect({
    id,
    x: 60,
    y: 10,
    width: 40,
    height: 20,
    fill: "rgba(247, 196, 49, 0.5)",
    stroke: "black",
    strokeWidth: 8,
    userGenerated: true,
    name: "drawing",
  });

describe("linked shapes and saving", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("linked-shape-persistence");
    ornate = new CogniteOrnate({ container: "#linked-shape-persistence" });
    ornate.history.rebase();
  });

  afterEach(() => {
    clearClipboard();
    ornate.destroy();
    document.body.innerHTML = "";
  });

  describe("diagram boxes", () => {
    it("export byte-for-byte what they exported before, configured, painted, hovered and selected", () => {
      const box = diagramBox();
      ornate.addShape([box]);
      const expectSameBytes = () =>
        expect(JSON.stringify(ornate.exportNodes([box.shape]))).toBe(
          JSON.stringify([exportedBeforeLinkedLooks(box.shape)])
        );

      expectSameBytes();
      applyRuleOutputToShape(box.shape, box.shape.id(), firing, {});
      expectSameBytes();
      applyRuleOutputToShape(box.shape, box.shape.id(), [], {}, { forceClear: true });
      box.shape.fire("mouseenter");
      expect(box.shape.getAttr("fill")).toBe(ANNOTATION_HOVER_FILL);
      expectSameBytes();
      setDiagramAnnotationSelection(ornate.stage, [box.shape]);
      expectSameBytes();
    });

    it("never get the link marker or a look, also when restyled on load", () => {
      const box = diagramBox();
      ornate.addShape([box]);
      restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage);
      expect(box.shape.attrs.manualLink).toBeUndefined();
      expect(lookNameOf(box.shape)).toBeUndefined();
    });
  });

  describe("drawings linked to an asset", () => {
    it("save their own style plus the link, never the look, rule paint or wash", () => {
      const rect = drawnRect();
      ornate.addShape([rect]);
      const [before] = ornate.exportNodes([rect.shape]);

      linkShapes([rect.shape], pumpLink, { ruleGroups });
      applyRuleOutputToShape(rect.shape, rect.shape.id(), firing, {});
      setDiagramAnnotationSelection(ornate.stage, [rect.shape]);
      rect.shape.fire("mouseenter");

      const [after] = ornate.exportNodes([rect.shape]);
      expect(after).toEqual({
        ...before,
        attrs: {
          ...before.attrs,
          coreAssetExternalId: "pump-1",
          coreAssetSpace: "sp",
          coreAssetName: "Pump 1",
          manualLink: "asset",
        },
      });
    });

    it("show the hover and selection wash of a diagram box", () => {
      const rect = drawnRect();
      ornate.addShape([rect]);
      linkShapes([rect.shape], pumpLink, { ruleGroups });

      rect.shape.fire("mouseenter");
      expect(rect.shape.getAttr("fill")).toBe(ANNOTATION_HOVER_FILL);
      rect.shape.fire("mouseleave");
      expect(rect.shape.getAttr("fill")).toBe(ANNOTATION_DEFAULT_FILL);
      setDiagramAnnotationSelection(ornate.stage, [rect.shape]);
      expect(rect.shape.getAttr("fill")).toBe(ANNOTATION_HOVER_FILL);
      setDiagramAnnotationSelection(ornate.stage, []);
      expect(rect.shape.getAttr("fill")).toBe(ANNOTATION_DEFAULT_FILL);
    });
  });

  describe("shapes linked before links were marked", () => {
    const legacyRect: OrnateShapeObject = {
      className: "Rect",
      attrs: {
        id: "legacy-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        x: 0,
        y: 0,
        width: 40,
        height: 20,
        fill: "transparent",
        stroke: ANNOTATION_DEFAULT_STROKE,
        strokeWidth: 3,
        cornerRadius: 4,
        strokeScaleEnabled: false,
        coreAssetExternalId: "pump-1",
        coreAssetName: "Pump 1",
        _diagramAnnotationHoverBound: true,
      },
      children: [],
    };
    const legacyLine: OrnateShapeObject = {
      className: "Line",
      attrs: {
        id: "legacy-line",
        type: "LINE",
        name: "drawing",
        userGenerated: true,
        points: [0, 0, 30, 30],
        stroke: "black",
        strokeWidth: 8,
        coreAssetExternalId: "pump-1",
      },
      children: [],
    };

    it("get the linked look on load without changing what they save, idempotently", () => {
      ornate.import([legacyRect, legacyLine]);
      ornate.addShape([diagramBox()]);
      const saved = JSON.stringify(ornate.export());

      expect(restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage)).toBeGreaterThan(0);
      const rect = ornate.stage.findOne("#legacy-1") as Konva.Rect;
      const line = ornate.stage.findOne("#legacy-line") as Konva.Line;
      expect(lookNameOf(rect)).toBe("asset");
      expect(lookNameOf(line)).toBe("asset");
      expect(line.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
      expect(line.strokeWidth()).toBe(3);
      expect(JSON.stringify(ornate.export())).toBe(saved);

      const restyledAgain = restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage);
      expect(restyledAgain).toBe(1);
      expect(lookNameOf(rect)).toBe("asset");
      expect(JSON.stringify(ornate.export())).toBe(saved);
    });

    it("bind the hover wash even when an old save carries the bound flag", () => {
      ornate.import([legacyRect]);
      restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage);
      const rect = ornate.stage.findOne("#legacy-1") as Konva.Rect;
      rect.fire("mouseenter");
      expect(rect.fill()).toBe(ANNOTATION_HOVER_FILL);
    });

    it("get their rule groups from scope on load, once", () => {
      const definition = makeBlueprintDefinition({
        ornateShapes: [legacyRect],
        ruleGroups,
        shapeRuleGroups: { "legacy-1": ["rg-manual"] },
      });
      // A linked shape's groups are derived from scope (tags), whatever its stored entry said.
      const scoped = applyRuleScope(definition, undefined);
      expect(scoped.shapeRuleGroups).toEqual({ "legacy-1": ["rg-sheet", "rg-pump"] });
      expect(scoped.repaired).toEqual([]);
      const again = { ...definition, shapeRuleGroups: scoped.shapeRuleGroups };
      expect(applyRuleScope(again, undefined).shapeRuleGroups).toBe(scoped.shapeRuleGroups);
    });
  });

  describe("copy and paste", () => {
    it("keeps the link, puts the look back on and resolves the copy's own rule groups", () => {
      const rect = drawnRect();
      ornate.addShape([rect]);
      const linkedGroups = linkShapes([rect.shape], pumpLink, { ruleGroups });

      copyNodes(ornate, [rect.shape]);
      const [pasted] = pasteClipboard(ornate);

      expect(pasted.id()).not.toBe("drawn-1");
      expect(pasted.attrs).toMatchObject({ coreAssetExternalId: "pump-1", manualLink: "asset" });
      expect(lookNameOf(pasted)).toBe("asset");
      expect((pasted as Konva.Rect).stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
      const [pastedSave] = ornate.exportNodes([pasted]);
      expect(pastedSave.attrs).toMatchObject({ fill: "rgba(247, 196, 49, 0.5)", stroke: "black" });

      const bp = makeBlueprintDefinition({
        ornateShapes: ornate.export(),
        ruleGroups,
        shapeRuleGroups: linkedGroups,
      });
      expect(inheritDiagramAnnotationShapeRuleGroups(bp)[pasted.id()]).toEqual([
        "rg-sheet",
        "rg-pump",
      ]);
      expect(resolveExplicitRuleGroupIdsForShape(bp, pasted.id(), {}, ornate.stage)).toEqual([
        "rg-sheet",
        "rg-pump",
      ]);
    });

    it("turns a pasted diagram box (its document stays behind) into a drawing linked to its asset", () => {
      const box = diagramBox();
      ornate.addShape([box]);
      copyNodes(ornate, [box.shape]);
      const [pasted] = pasteClipboard(ornate);

      expect(pasted.attrs.parentFileId).toBeUndefined();
      expect(lookNameOf(pasted)).toBe("asset");
      expect((pasted as Konva.Rect).cornerRadius()).toBe(ANNOTATION_DEFAULT_CORNER_RADIUS);
    });
  });

  describe("undo and redo", () => {
    let state: Record<string, string[]>;
    /** What the adapter sees: like React state, it only catches up on the next render. */
    let rendered: Record<string, string[]>;

    beforeEach(() => {
      state = {};
      rendered = state;
      ornate.history.setAdapter(
        createBlueprintHistoryAdapter({
          getShapeRuleGroups: () => rendered,
          updateShapeRuleGroups: (updater) => {
            state = updater(state) ?? {};
            rendered = state;
          },
        })
      );
    });

    const bp = (): Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups"> => ({
      ruleGroups,
      shapeRuleGroups: state,
    });

    function record(label: string, change: () => Record<string, string[]>) {
      ornate.history.refreshMeta();
      state = change();
      recordWithShapeRuleGroups(state, () => ornate.emitSaveEvent({ history: label }));
      rendered = state;
    }

    function addLinkedRect() {
      const rect = drawnRect();
      ornate.addShape([rect]);
      ornate.history.rebase();
      record(HISTORY_LABELS.linkResource, () => linkShapes([rect.shape], pumpLink, bp()));
      return rect.shape as Konva.Rect;
    }

    it("link is one step: undo takes off the link, the look and the groups; redo puts them back", () => {
      const rect = addLinkedRect();
      expect(ornate.history.getState().undoLabel).toBe("Link resource");

      ornate.history.undo();
      expect(rect.attrs.coreAssetExternalId).toBeUndefined();
      expect(lookNameOf(rect)).toBeUndefined();
      expect(rect.stroke()).toBe("black");
      expect(state).toEqual({});

      ornate.history.redo();
      expect(rect.attrs.coreAssetExternalId).toBe("pump-1");
      expect(lookNameOf(rect)).toBe("asset");
      expect(rect.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
      expect(state).toEqual({ "drawn-1": ["rg-sheet", "rg-pump"] });
    });

    it("unlink is one step: undo brings the link, look and groups back", () => {
      const rect = addLinkedRect();
      record(HISTORY_LABELS.unlinkResource, () => unlinkShapes([rect], bp()));
      expect(lookNameOf(rect)).toBeUndefined();
      expect(state).toEqual({});

      ornate.history.undo();
      expect(lookNameOf(rect)).toBe("asset");
      expect(state).toEqual({ "drawn-1": ["rg-sheet", "rg-pump"] });

      ornate.history.redo();
      expect(lookNameOf(rect)).toBeUndefined();
      expect(rect.fill()).toBe("rgba(247, 196, 49, 0.5)");
      expect(state).toEqual({});
    });

    it("other steps leave the groups of a linked drawing alone", () => {
      const rect = addLinkedRect();
      rect.x(200);
      ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
      state = { "drawn-1": ["rg-sheet", "rg-pump", "rg-toggled"] };
      rendered = state;

      ornate.history.undo();
      expect(rect.x()).toBe(60);
      expect(state).toEqual({ "drawn-1": ["rg-sheet", "rg-pump", "rg-toggled"] });
    });

    it("undoing a delete brings the drawing back with its look", () => {
      const rect = addLinkedRect();
      ornate.history.refreshMeta();
      rect.destroy();
      state = {};
      ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });

      ornate.history.undo();
      const restored = ornate.stage.findOne("#drawn-1") as Konva.Rect;
      expect(restored).toBeDefined();
      expect(lookNameOf(restored)).toBe("asset");
      expect(restored.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
      expect(state).toEqual({ "drawn-1": ["rg-sheet", "rg-pump"] });
    });
  });
});
