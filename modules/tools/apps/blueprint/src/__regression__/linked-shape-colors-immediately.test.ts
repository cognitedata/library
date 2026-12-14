/**
 * REGRESSION: linking a shape to an asset or time series colors it right away and keeps it in sync.
 *
 * History: nothing told rule evaluation that a link changed, its fetch cache ignored links, and
 * undo/redo of a link did not ask for a repaint. Shapes stayed uncolored until an unrelated edit
 * (for example a background color) triggered an evaluation.
 *
 * LOCK: link, re-link, unlink and their undo/redo dispatch `RULE_EVAL_STAGE_HYDRATED_EVENT` for the
 * changed shapes; the evaluation key and fetch cache include each shape's linked resource; a
 * linked shape without values is refetched even without rule groups of its own.
 * The end-to-end paint (hook running a pass) is covered in `useRuleGroupEvaluation.test.ts`.
 */
import {
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  buildRuleEvaluationQueryKey,
  linkedShapeKeysFromBlueprint,
  unresolvedHydratedShapeKeys,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import Konva from "konva";
import { afterEach, describe, expect, it, vi } from "vitest";

describe("link changes reach rule evaluation", () => {
  const listener = vi.fn();
  afterEach(() => {
    document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    listener.mockClear();
  });
  const painted = () => listener.mock.calls.map((c) => (c[0] as CustomEvent).detail.shapeKeys);

  it("asks for a paint on link, unlink and their undo and redo", () => {
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    const node = new Konva.Rect({
      id: "drawn",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
    });
    linkShapes([node], { kind: "asset", externalId: "E-401A" }, { ruleGroups: [] });
    unlinkShapes([node], { ruleGroups: [] });
    expect(painted()).toEqual([["drawn"], ["drawn"]]);

    listener.mockClear();
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => ({}),
      updateShapeRuleGroups: vi.fn(),
    });
    const result = { addedKeys: [], removedKeys: [], changedKeys: ["drawn"], touchedNodes: [node] };
    const diff = { nodes: new Map(), order: new Map() };
    for (const label of ["Link resource", "Unlink resource"]) {
      adapter.onApplied?.({ direction: "undo", label, diff, result });
      adapter.onApplied?.({ direction: "redo", label, diff, result });
    }
    expect(painted()).toEqual([["drawn"], ["drawn"], ["drawn"], ["drawn"]]);
  });

  it("carries the rule groups the link assigned, and none once unlinked", () => {
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    const node = new Konva.Rect({
      id: "drawn",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
    });
    const groups = (index: number) =>
      (listener.mock.calls[index][0] as CustomEvent).detail.ruleGroupsByShape;
    const blueprint = {
      ruleGroups: [makeRuleGroup({ id: "rg-pump", tags: ["E-401A"] })],
      ruleBundles: [],
      shapeRuleGroups: {},
    };
    const linked = linkShapes([node], { kind: "asset", externalId: "E-401A" }, blueprint);
    expect(groups(0)).toEqual({ drawn: ["rg-pump"] });
    unlinkShapes([node], { ...blueprint, shapeRuleGroups: linked });
    expect(groups(1)).toEqual({ drawn: [] });
  });

  it("keys the evaluation by what each shape is linked to, and refetches linked shapes", () => {
    const blueprintWith = (link: Record<string, unknown>) =>
      makeBlueprintDefinition({
        shapeRuleGroups: {},
        ornateShapes: [
          { className: "Rect", attrs: { id: "drawn", type: "RECT", ...link }, children: [] },
        ] as never,
      });
    const unlinked = blueprintWith({});
    const linked = blueprintWith({ coreAssetExternalId: "E-401A", manualLink: "asset" });
    expect(buildRuleEvaluationQueryKey(linked, null)).not.toEqual(
      buildRuleEvaluationQueryKey(unlinked, null)
    );
    expect(
      buildRuleEvaluationQueryKey(blueprintWith({ coreAssetExternalId: "E-402" }), null)
    ).not.toEqual(buildRuleEvaluationQueryKey(linked, null));

    const data = { assets: [], timeseries: [], datapoints: [], propertyBindingsByShape: {} };
    expect(
      unresolvedHydratedShapeKeys(
        ["drawn"],
        {},
        data,
        new Set(),
        linkedShapeKeysFromBlueprint(linked)
      )
    ).toEqual(["drawn"]);
    expect(
      unresolvedHydratedShapeKeys(
        ["drawn"],
        {},
        data,
        new Set(),
        linkedShapeKeysFromBlueprint(unlinked)
      )
    ).toEqual([]);
  });
});
