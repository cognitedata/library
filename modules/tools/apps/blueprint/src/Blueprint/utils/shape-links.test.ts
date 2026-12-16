import { RULE_EVAL_STAGE_HYDRATED_EVENT } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { makeRuleGroup } from "@/test-utils/factories";
import Konva from "konva";
import { afterEach, describe, expect, it, vi } from "vitest";

import { linkKindsOf, linkShapes, unlinkShapes } from "./shape-links";

const ruleGroups = [
  makeRuleGroup({ id: "rg-sheet", tags: [] }),
  makeRuleGroup({ id: "rg-pump", tags: ["pump-1"] }),
  makeRuleGroup({ id: "rg-ts", tags: ["ts-1"] }),
];

const rect = (attrs: Record<string, unknown> = {}) =>
  new Konva.Rect({ id: "r1", type: "RECT", name: "drawing", userGenerated: true, ...attrs });

describe("linkKindsOf", () => {
  it("lets drawings take either link and other shapes an asset link", () => {
    expect(linkKindsOf(rect())).toEqual(["asset", "timeseries"]);
    expect(linkKindsOf(rect({ coreAssetExternalId: "pump-1" }))).toEqual(["asset", "timeseries"]);
    expect(linkKindsOf(new Konva.Text({ id: "t1", type: "TEXT" }))).toEqual([
      "asset",
      "timeseries",
    ]);
  });

  it("offers nothing for documents and shapes linked another way", () => {
    expect(linkKindsOf(new Konva.Group({ id: "doc", type: "FILE_URL" }))).toEqual([]);
    expect(linkKindsOf(rect({ coreTimeseriesExternalId: "ts-1" }))).toEqual([]);
    expect(linkKindsOf(rect({ parentFileId: "file-1", coreAssetExternalId: "pump-1" }))).toEqual(
      []
    );
  });
});

describe("linkShapes", () => {
  it("links text to an asset with the asset attrs and keeps the wording", () => {
    const text = new Konva.Text({ id: "t1", type: "TEXT", text: "Label" });
    const next = linkShapes(
      [text],
      { kind: "asset", externalId: "pump-1", space: "sp", name: "Pump 1" },
      { ruleGroups }
    );
    expect(text.attrs).toMatchObject({
      coreAssetExternalId: "pump-1",
      coreAssetSpace: "sp",
      coreAssetName: "Pump 1",
      text: "Label",
    });
    expect(text.attrs.manualLink).toBe("asset");
    expect(next).toEqual({ t1: ["rg-sheet", "rg-pump"] });
  });

  it("links text to a time series without replacing its wording", () => {
    const text = new Konva.Text({ id: "t1", type: "TEXT" });
    linkShapes([text], { kind: "timeseries", externalId: "ts-1" }, { ruleGroups });
    expect(text.attrs.coreTimeseriesExternalId).toBe("ts-1");
    expect(text.text()).toBe("");
  });

  it("names the link after the id when the resource has no name, and keeps one link per shape", () => {
    const node = rect();
    linkShapes([node], { kind: "asset", externalId: "pump-1" }, { ruleGroups });
    const next = linkShapes(
      [node],
      { kind: "timeseries", externalId: "ts-1" },
      { ruleGroups, shapeRuleGroups: { r1: ["rg-sheet", "rg-pump"] } }
    );
    expect(node.attrs.coreAssetExternalId).toBeUndefined();
    expect(node.attrs).toMatchObject({
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesName: "ts-1",
      coreTimeseriesUnit: "",
      manualLink: "timeseries",
    });
    // The asset's groups go with the asset link; the untagged group (its rule reads nothing, so it
    // runs on every kind) and the series' tagged group apply to the time series link.
    expect(next).toEqual({ r1: ["rg-sheet", "rg-ts"] });
  });
});

describe("linkShapes unit", () => {
  const link = (target: Partial<Parameters<typeof linkShapes>[1]>) => {
    const node = rect();
    linkShapes([node], { kind: "timeseries", externalId: "ts-1", ...target }, { ruleGroups });
    return node.attrs.coreTimeseriesUnit;
  };

  it("stores the catalog symbol, else the unit text, else nothing", () => {
    const unitCatalog = new Map([["pressure:psi", "psi"]]);
    expect(link({ unitExternalId: "pressure:psi", unit: "PSI_A", unitCatalog })).toBe("psi");
    expect(link({ unit: " bar " })).toBe("bar");
    expect(link({})).toBe("");
  });
});

describe("unlinkShapes", () => {
  it("unlinks chips and diagram boxes: link attrs cleared, the groups their link gave them removed", () => {
    const chip = rect({
      id: "chip",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesName: "TS",
      parentAssetShapeId: "asset-shape",
    });
    const box = rect({
      id: "ann-1-shape-file-1",
      parentFileId: "file-1",
      coreAssetExternalId: "pump-1",
      text: "Pump",
    });
    const next = unlinkShapes([chip, box], {
      ruleGroups,
      shapeRuleGroups: { chip: ["rg-ts"], "ann-1-shape-file-1": ["rg-sheet", "rg-pump"] },
    });

    // An unlinked shape's groups are only what is stored for it; its link's entry goes with the link.
    expect(next).toEqual({});
    for (const node of [chip, box]) {
      for (const key of [
        "coreAssetExternalId",
        "coreTimeseriesExternalId",
        "parentAssetShapeId",
        "text",
      ]) {
        expect(node.attrs[key]).toBeUndefined();
      }
    }
    expect(box.attrs.parentFileId).toBe("file-1");
  });

  it("unlinking a chip drops its hidden-unit choice with the link", () => {
    const chip = rect({ id: "chip", coreTimeseriesExternalId: "ts-1", hideUnit: true });
    unlinkShapes([chip], { ruleGroups, shapeRuleGroups: {} });
    expect(chip.attrs.hideUnit).toBeUndefined();
  });

  it("leaves shapes without a link as they are", () => {
    const node = rect({ fill: "red" });
    const before = { ...node.attrs };
    expect(unlinkShapes([node], { ruleGroups, shapeRuleGroups: { r1: ["rg-sheet"] } })).toEqual({
      r1: ["rg-sheet"],
    });
    expect(node.attrs).toMatchObject(before);
  });
});

describe("linked text wording", () => {
  const userText = () =>
    new Konva.Text({
      id: "t1",
      type: "TEXT",
      name: "drawing",
      userGenerated: true,
      text: "Discharge pressure",
      richTextHtml: "<b>Discharge pressure</b>",
    });
  const wording = (node: Konva.Node) => ({
    text: node.attrs.text,
    richTextHtml: node.attrs.richTextHtml,
  });
  const typed = { text: "Discharge pressure", richTextHtml: "<b>Discharge pressure</b>" };

  it("keeps what the user typed through link, re-link and unlink", () => {
    const node = userText();
    linkShapes([node], { kind: "asset", externalId: "pump-1", name: "Pump 1" }, { ruleGroups });
    expect(wording(node)).toEqual(typed);
    expect(node.attrs.coreAssetName).toBe("Pump 1");

    linkShapes([node], { kind: "timeseries", externalId: "ts-1", name: "TS 1" }, { ruleGroups });
    expect(wording(node)).toEqual(typed);
    linkShapes([node], { kind: "asset", externalId: "pump-2", name: "Pump 2" }, { ruleGroups });
    expect(wording(node)).toEqual(typed);
    expect(node.attrs.coreAssetName).toBe("Pump 2");

    unlinkShapes([node], { ruleGroups });
    expect(wording(node)).toEqual(typed);
    expect(node.attrs.coreAssetExternalId).toBeUndefined();
  });

  it("keeps wording edited while linked, and leaves images named by their link", () => {
    const node = userText();
    linkShapes([node], { kind: "asset", externalId: "pump-1", name: "Pump 1" }, { ruleGroups });
    node.setAttr("text", "Edited");
    unlinkShapes([node], { ruleGroups });
    expect(node.attrs.text).toBe("Edited");

    const image = new Konva.Image({ id: "i1", type: "IMAGE", image: undefined });
    linkShapes([image], { kind: "asset", externalId: "pump-1", name: "Pump 1" }, { ruleGroups });
    expect(image.attrs.text).toBe("Pump 1");
    unlinkShapes([image], { ruleGroups });
    expect(image.attrs.text).toBeUndefined();
  });
});

describe("rule evaluation is asked to paint changed links", () => {
  const listener = vi.fn();
  afterEach(() => {
    document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    listener.mockClear();
  });
  const keys = () => listener.mock.calls.map((c) => (c[0] as CustomEvent).detail.shapeKeys);

  it("on link, re-link and unlink, for the shapes that changed", () => {
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    const node = rect();
    const frozen = new Konva.Group({ id: "doc", type: "FILE_URL" });
    linkShapes([node, frozen], { kind: "asset", externalId: "pump-1" }, { ruleGroups });
    expect(keys()).toEqual([["r1"]]);
    linkShapes([node], { kind: "timeseries", externalId: "ts-1" }, { ruleGroups });
    unlinkShapes([node], { ruleGroups });
    expect(keys()).toEqual([["r1"], ["r1"], ["r1"]]);
  });

  it("not when nothing could be linked", () => {
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    linkShapes(
      [new Konva.Group({ id: "doc", type: "FILE_URL" })],
      { kind: "asset", externalId: "pump-1" },
      { ruleGroups }
    );
    expect(listener).not.toHaveBeenCalled();
  });
});
