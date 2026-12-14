import { applyRuleOutputToShape } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import { syncLinkedShapeLook } from "@/Blueprint/utils/annotation-canvas";
import { isAssetAnnotationTarget } from "@/Blueprint/utils/annotation-targets";
import {
  createBlueprintHistoryAdapter,
  recordWithShapeRuleGroups,
} from "@/Blueprint/utils/canvas-history-adapter";
import { deriveShapeRuleGroups } from "@/Blueprint/utils/rule-targeting";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { clearClipboard, copyNodes, pasteClipboard } from "@/ornate/actions/clipboard";
import { applyStyleToNodes, readNodeStyle, styleFamilyOfNode } from "@/ornate/actions/style";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { CogniteOrnate } from "@/ornate/ornate";
import { Text } from "@/ornate/shapes/text/text";
import { textFramePaint } from "@/ornate/shapes/text/text-frame";
import * as download from "@/ornate/utils/download-url";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const attrs = {
  id: "label",
  type: "TEXT",
  name: "drawing",
  userGenerated: true,
  text: "Pressure",
  fontSize: 18,
  fill: "green",
  width: 64,
  height: 24,
  x: 10,
  y: 12,
} as const;
const blueprint = { ruleGroups: [] };

describe("text frames", () => {
  let ornate: CogniteOrnate;
  beforeEach(() => {
    mountOrnateContainer("framed-text");
    ornate = new CogniteOrnate({ container: "#framed-text" });
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => ({}),
        updateShapeRuleGroups: () => {},
      })
    );
  });
  afterEach(() => {
    clearClipboard();
    ornate.destroy();
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  it.each([undefined, "asset-1"])(
    "preserves pre-frame export bytes for legacy text (asset %s)",
    (asset) => {
      const config = asset ? { ...attrs, coreAssetExternalId: asset } : attrs;
      const expected = JSON.stringify(ornate.exportNodes([new Konva.Text(config)]));
      const node = new Text(config).shape;
      ornate.layers.main.add(node);
      syncLinkedShapeLook(node);
      applyRuleOutputToShape(
        node,
        node.id(),
        asset ? [{ id: "rg", fill: "#cc0000", stroke: "red" }] : [],
        {}
      );
      expect(JSON.stringify(ornate.exportNodes([node]))).toBe(expected);
      expect(node.getSelfRect().width).toBeCloseTo(asset ? 74.2 : 64);
      expect(readNodeStyle(node, "text")).toMatchObject({
        textBackground: "transparent",
        textBorder: "transparent",
      });
    }
  );

  it.each(["asset", "timeseries"] as const)(
    "undoes and redoes %s links without changing custom styles",
    (kind) => {
      const text = new Text({
        ...attrs,
        textBackground: "blue",
        textBorder: "red",
        textBorderWidth: 8,
      });
      const node = text.shape;
      ornate.addShape([text]);
      ornate.history.rebase();
      const groups = linkShapes([node], { kind, externalId: "resource" }, blueprint);
      recordWithShapeRuleGroups(groups, () =>
        ornate.emitSaveEvent({ history: HISTORY_LABELS.linkResource })
      );
      const linkedText = attrs.text;
      const verify = () => {
        expect(node.text()).toBe(linkedText);
        if (kind === "timeseries") {
          expect(node.attrs).toMatchObject({ fill: "#FFFFFF", textBackground: "#1A1A2E" });
          expect(readNodeStyle(node, "text")).toEqual({ fontSize: "18" });
          expect(applyStyleToNodes(ornate, [node], { fill: "orange" })).toBe(0);
        } else {
          expect(readNodeStyle(node, "text")).toMatchObject({
            fill: "green",
            textBackground: "blue",
          });
          applyRuleOutputToShape(
            node,
            node.id(),
            [{ id: "rg", fill: "#cc0000", stroke: "orange", strokeWidth: 5 }],
            {}
          );
          expect(textFramePaint(node)).toMatchObject({
            fill: "rgba(204, 0, 0, 0.25)",
            stroke: "orange",
            strokeWidth: 5,
          });
          expect(node.attrs).toMatchObject({
            fill: "green",
            textBackground: "blue",
            textBorder: "red",
          });
          applyRuleOutputToShape(node, node.id(), [], {});
          expect(textFramePaint(node)).toBeUndefined();
        }
        expect(ornate.exportNodes([node])[0].attrs).toMatchObject({
          fill: "green",
          textBackground: "blue",
          textBorder: "red",
          text: linkedText,
        });
      };
      verify();
      ornate.history.undo();
      expect(node.text()).toBe("Pressure");
      expect(node.attrs.manualLink).toBeUndefined();
      ornate.history.redo();
      verify();
      recordWithShapeRuleGroups(unlinkShapes([node], blueprint), () =>
        ornate.emitSaveEvent({ history: HISTORY_LABELS.unlinkResource })
      );
      expect(node.attrs).toMatchObject({
        fill: "green",
        textBackground: "blue",
        textBorder: "red",
      });
      ornate.history.undo();
      verify();
      ornate.history.redo();
      expect(node.attrs.manualLink).toBeUndefined();
      expect(node.attrs.textBackground).toBe("blue");
    }
  );

  it("REGRESSION: linking text to an asset keeps the wording the user typed", () => {
    const text = new Text({ ...attrs, richTextHtml: "<b>Pressure</b>" });
    const node = text.shape;
    ornate.addShape([text]);
    ornate.history.rebase();
    const target = { kind: "asset", externalId: "E-401A", name: "Heat exchanger" } as const;
    const link = (groups: ReturnType<typeof linkShapes>, label: string) =>
      recordWithShapeRuleGroups(groups, () => ornate.emitSaveEvent({ history: label }));
    const verify = () => {
      expect(node.text()).toBe("Pressure");
      expect(node.attrs).toMatchObject({ coreAssetName: "Heat exchanger" });
      expect(node.attrs.richTextHtml).toBe("<b>Pressure</b>");
      expect(ornate.exportNodes([node])[0].attrs).toMatchObject({
        text: "Pressure",
        coreAssetName: "Heat exchanger",
        richTextHtml: "<b>Pressure</b>",
      });
    };

    link(linkShapes([node], target, blueprint), HISTORY_LABELS.linkResource);
    verify();
    applyRuleOutputToShape(node, node.id(), [{ id: "rg", fill: "#cc0000" }], {});
    node.text("Pressure");
    ornate.history.undo();
    expect(node.attrs.coreAssetExternalId).toBeUndefined();
    expect(node.text()).toBe("Pressure");
    ornate.history.redo();
    verify();
    link(unlinkShapes([node], blueprint), HISTORY_LABELS.unlinkResource);
    expect(node.text()).toBe("Pressure");
    expect(node.attrs.richTextHtml).toBe("<b>Pressure</b>");
    ornate.history.undo();
    verify();
  });

  it("draws the background and border and keeps the editor on the glyph origin", () => {
    const text = new Text({
      ...attrs,
      textBackground: "blue",
      textBorder: "red",
      textBorderWidth: 8,
    });
    ornate.addShape([text]);
    const node = text.shape;
    expect(node.getClientRect().x).toBeCloseTo(10 - 8 - 3.6);
    expect(node.getClientRect().width).toBeCloseTo(64 + 2 * (8 + 3.6));
    node.fontSize(36);
    expect(node.getClientRect().width).toBeCloseTo(64 + 2 * (8 + 7.2));
    const ctx = ornate.layers.main.getContext()._context;
    const colors: unknown[] = [];
    vi.spyOn(ctx, "fill").mockImplementation(() => {
      colors.push(ctx.fillStyle);
    });
    vi.spyOn(ctx, "stroke").mockImplementation(() => {
      colors.push(ctx.strokeStyle);
    });
    ornate.layers.main.drawScene();
    expect(colors).toEqual(expect.arrayContaining(["blue", "red"]));
    ornate.tools.TEXT.onTextEdit(node);
    const editor = document.querySelector<HTMLElement>(".div-textbox");
    expect(editor?.style.left).toBe("10px");
    expect(editor?.style.top).toBe("12px");
  });

  it("keeps asset text styleable and permits size and wording edits under the chip look", () => {
    const text = new Text(attrs);
    ornate.addShape([text]);
    linkShapes([text.shape], { kind: "asset", externalId: "asset" }, blueprint);
    expect(
      applyStyleToNodes(ornate, [text.shape], {
        fill: "yellow",
        textBackground: "blue",
        textBorderWidth: 3,
        textBorder: "red",
      })
    ).toBe(1);
    linkShapes([text.shape], { kind: "timeseries", externalId: "ts" }, blueprint);
    expect(
      applyStyleToNodes(ornate, [text.shape], { fontSize: "32", textBackground: "pink" })
    ).toBe(1);
    text.shape.text("Discharge pressure");
    unlinkShapes([text.shape], blueprint);
    expect(text.shape.attrs).toMatchObject({
      text: "Discharge pressure",
      fontSize: 32,
      fill: "yellow",
      textBackground: "blue",
      textBorder: "red",
    });
  });

  it("keeps a three screen-pixel asset outline as zoom changes", () => {
    const text = new Text({ ...attrs, coreAssetExternalId: "asset" });
    ornate.addShape([text]);
    const ctx = ornate.layers.main.getContext()._context;
    const ratio = ornate.layers.main.getContext().getCanvas().getPixelRatio();
    const resets = vi.spyOn(ctx, "setTransform");
    const strokes: number[] = [];
    vi.spyOn(ctx, "stroke").mockImplementation(() => {
      if (ctx.strokeStyle !== "#d46ce3") return;
      expect(resets.mock.lastCall).toEqual([ratio, 0, 0, ratio, 0, 0]);
      strokes.push(ctx.lineWidth);
    });
    for (const zoom of [0.25, 2]) {
      ornate.stage.scale({ x: zoom, y: zoom });
      ornate.layers.main.drawScene();
      expect(text.shape.getClientRect().width).toBeCloseTo((64 + 2 * 3.6) * zoom + 3);
    }
    expect(strokes).toEqual([3, 3]);
  });

  it("keeps unlinked sheet text styleable and out of derived assignments and badge targeting", () => {
    const text = new Text({ ...attrs, parentFileId: "document" });
    ornate.addShape([text]);
    expect(styleFamilyOfNode(text.shape)).toBe("text");
    expect(isAssetAnnotationTarget(text.shape.attrs)).toBe(false);
    const stored = {};
    expect(
      deriveShapeRuleGroups(
        makeBlueprintDefinition({
          ornateShapes: ornate.export(),
          ruleGroups: [makeRuleGroup({ id: "unscoped", tags: [] })],
          shapeRuleGroups: stored,
        }),
        undefined
      )
    ).toBe(stored);
  });

  it.each([false, true])(
    "exports rule-painted text with its saved color and latest wording (grouped: %s)",
    (grouped) => {
      const text = new Text(attrs);
      const group = new Konva.Group({ id: "group", type: "GROUP" });
      const node = text.shape;
      if (grouped) {
        group.add(node);
        ornate.layers.main.add(group);
      } else ornate.addShape([text]);
      applyRuleOutputToShape(node, node.id(), [{ id: "bulk", fill: "#ef4444" }], {});
      expect(node.fill()).not.toBe("green");
      node.text("Edited while painted");
      const [saved] = ornate.exportNodes([grouped ? group : node]);
      const result = grouped ? saved.children[0] : saved;
      expect(result.attrs).toMatchObject({ fill: "green", text: "Edited while painted" });
      expect(result.attrs).not.toHaveProperty("_originalAttrs");
      expect(result.attrs).not.toHaveProperty("opacity");
      linkShapes([node], { kind: "asset", externalId: "asset" }, blueprint);
      expect(node.fill()).toBe("green");
    }
  );

  it("removes default frame attrs when the user returns to None", () => {
    const text = new Text(attrs);
    ornate.addShape([text]);
    const before = JSON.stringify(ornate.exportNodes([text.shape]));
    applyStyleToNodes(ornate, [text.shape], {
      textBackground: "blue",
      textBorder: "red",
      textBorderWidth: 12,
    });
    applyStyleToNodes(ornate, [text.shape], {
      textBackground: "transparent",
      textBorder: "transparent",
      textBorderWidth: 3,
    });
    expect(JSON.stringify(ornate.exportNodes([text.shape]))).toBe(before);
  });

  it("copies and deletes the asset box with its text; draws the box into the PDF raster", async () => {
    const text = new Text({ ...attrs, coreAssetExternalId: "asset-1" });
    ornate.addShape([text]);
    copyNodes(ornate, [text.shape]);
    const [copy] = pasteClipboard(ornate);
    expect(copy.getClientRect().width).toBeCloseTo(text.shape.getClientRect().width);
    copy.destroy();
    expect(ornate.stage.find(".drawing")).toHaveLength(1);
    ornate.layers.main.add(new Konva.Group({ name: "FILE_URL", width: 100, height: 80 }));
    const ctx = ornate.layers.main.getContext()._context;
    const strokes: unknown[] = [];
    vi.spyOn(ctx, "stroke").mockImplementation(() => {
      strokes.push(ctx.strokeStyle);
    });
    vi.spyOn(HTMLCanvasElement.prototype, "toDataURL").mockReturnValue(
      "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    );
    const save = vi.spyOn(download, "downloadURL").mockImplementation(() => {});
    await ornate.download("text");
    expect(strokes).toContain("#d46ce3");
    expect(save).toHaveBeenCalledWith(expect.stringContaining("data:application/pdf"), "text.pdf");
  });
});
