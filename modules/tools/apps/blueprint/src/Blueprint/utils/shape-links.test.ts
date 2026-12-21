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

describe("shape-links", () => {
  const listener = vi.fn();
  afterEach(() => {
    document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    listener.mockClear();
  });

  it("offers asset/timeseries for drawings and nothing for documents or already-linked chips", () => {
    expect(linkKindsOf(rect())).toEqual(["asset", "timeseries"]);
    expect(linkKindsOf(new Konva.Group({ id: "doc", type: "FILE_URL" }))).toEqual([]);
    expect(linkKindsOf(rect({ coreTimeseriesExternalId: "ts-1" }))).toEqual([]);
  });

  it("links, re-links, resolves units, and preserves user text wording", () => {
    const text = new Konva.Text({
      id: "t1",
      type: "TEXT",
      name: "drawing",
      userGenerated: true,
      text: "Label",
    });
    const next = linkShapes(
      [text],
      { kind: "asset", externalId: "pump-1", space: "sp", name: "Pump 1" },
      { ruleGroups }
    );
    expect(text.attrs).toMatchObject({
      coreAssetExternalId: "pump-1",
      text: "Label",
      manualLink: "asset",
    });
    expect(next).toEqual({ t1: ["rg-sheet", "rg-pump"] });

    const unitCatalog = new Map([["pressure:psi", "psi"]]);
    const reLinked = linkShapes(
      [text],
      { kind: "timeseries", externalId: "ts-1", unitExternalId: "pressure:psi", unitCatalog },
      { ruleGroups, shapeRuleGroups: next }
    );
    expect(text.attrs.coreAssetExternalId).toBeUndefined();
    expect(text.attrs).toMatchObject({
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesUnit: "psi",
      text: "Label",
    });
    expect(reLinked).toEqual({ t1: ["rg-sheet", "rg-ts"] });
  });

  it("unlinks chips and diagram boxes and dispatches rule-eval repaint", () => {
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    const chip = rect({ id: "chip", coreTimeseriesExternalId: "ts-1", hideUnit: true });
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
    expect(next).toEqual({});
    expect(chip.attrs.coreTimeseriesExternalId).toBeUndefined();
    expect(chip.attrs.hideUnit).toBeUndefined();
    expect(box.attrs.parentFileId).toBe("file-1");
    expect(listener).toHaveBeenCalledTimes(1);
  });
});
