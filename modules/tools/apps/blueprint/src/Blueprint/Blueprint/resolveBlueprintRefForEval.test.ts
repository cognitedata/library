import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { afterEach, describe, expect, it } from "vitest";

import { computeRuleEnabledSig, resolveBlueprintRefForEval } from "./useRuleGroupEvaluation";
import { mergePendingShapeRuleGroups, recoilRuleGraphCaughtUp } from "./useRuleGroupEvaluation.lib";

const group = (id: string, enabled: boolean): RuleGroup => ({
  id,
  name: id,
  enabled,
  rules: [],
});

function makeBlueprint(
  overrides: Pick<BlueprintDefinition, "ruleGroups"> & Partial<BlueprintDefinition>
): BlueprintDefinition {
  return {
    externalId: "bp-1",
    name: "Test",
    createdBy: { email: "test@example.com", role: "editor" },
    lastOpened: 0,
    nonPDFFiles: [],
    ornateShapes: [],
    timeSeriesTags: [],
    ruleBundles: [],
    ...overrides,
  };
}

describe("resolveBlueprintRefForEval", () => {
  afterEach(() => {
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("returns pending snapshot when Recoil enabled sig lags toggle-only persist", () => {
    const recoil = makeBlueprint({
      id: "bp-1",
      ruleGroups: [group("g1", false)],
    });
    const pending = makeBlueprint({
      id: "bp-1",
      ruleGroups: [group("g1", true)],
    });
    pendingRuleGraphSnapshotRef.current = pending;

    const resolved = resolveBlueprintRefForEval(recoil, undefined);
    expect(resolved?.ruleGroups).toBe(pending.ruleGroups);
    expect(computeRuleEnabledSig(resolved?.ruleGroups, resolved?.ruleBundles)).toContain("g1:1");
  });

  it("returns Recoil when enabled sig matches pending snapshot", () => {
    const recoil = makeBlueprint({
      id: "bp-1",
      ruleGroups: [group("g1", true)],
    });
    pendingRuleGraphSnapshotRef.current = { ...recoil };

    const resolved = resolveBlueprintRefForEval(recoil, undefined);
    expect(computeRuleEnabledSig(resolved?.ruleGroups, resolved?.ruleBundles)).toBe(
      computeRuleEnabledSig(recoil.ruleGroups, recoil.ruleBundles)
    );
  });

  it("ignores pending snapshot from a different blueprint after navigation", () => {
    const recoil = makeBlueprint({
      externalId: "bp-a",
      ruleGroups: [group("g-a", false)],
    });
    pendingRuleGraphSnapshotRef.current = makeBlueprint({
      externalId: "bp-b",
      ruleGroups: [group("g-b", true)],
    });

    const resolved = resolveBlueprintRefForEval(recoil, undefined);
    expect(resolved).toBe(recoil);
    expect(resolved?.externalId).toBe("bp-a");
  });
});

describe("resolveBlueprintRefForEval with a pending structural snapshot", () => {
  const recoil = makeBlueprint({
    ruleGroups: [group("g1", false)],
    shapeRuleGroups: { a: ["g1"], b: ["g1"] },
  });
  const pending = makeBlueprint({
    ruleGroups: [group("g1", true)],
    shapeRuleGroups: { a: ["g1"], b: ["g1"], c: ["g1"] },
  });

  it("takes the rule graph from pending and shape data from the live blueprint", () => {
    const live = makeBlueprint({
      ruleGroups: [group("g1", false)],
      ornateShapes: [{ className: "Rect", attrs: { id: "n" }, children: [] }] as never,
      shapeRuleGroups: { a: ["g1"], b: ["g1"], n: ["g1"] },
    });
    const resolved = resolveBlueprintRefForEval(live, pending, recoil.shapeRuleGroups);
    expect(resolved?.ruleGroups).toBe(pending.ruleGroups);
    expect(resolved?.ornateShapes).toBe(live.ornateShapes);
    expect(resolved?.shapeRuleGroups).toEqual({ a: ["g1"], b: ["g1"], c: ["g1"], n: ["g1"] });
  });

  it("keeps assignments made by the structural persist while Recoil lags", () => {
    const resolved = resolveBlueprintRefForEval(recoil, pending, recoil.shapeRuleGroups);
    expect(resolved?.shapeRuleGroups?.c).toEqual(["g1"]);
  });

  it("returns pending untouched when there is no live blueprint", () => {
    expect(resolveBlueprintRefForEval(undefined, pending)).toBe(pending);
  });

  it("lets live win over pending for keys that moved since the snapshot", () => {
    expect(
      mergePendingShapeRuleGroups(
        { a: ["g2"], b: ["g1"] },
        { a: ["g1"], b: [] },
        { a: ["g1"], b: ["g1"] }
      )
    ).toEqual({ a: ["g2"], b: [] });
  });

  it("drops keys the pending snapshot removed when live did not touch them", () => {
    expect(mergePendingShapeRuleGroups({ a: ["g1"] }, {}, { a: ["g1"] })).toEqual({});
  });

  it("releases on rule graph match regardless of shapeRuleGroups", () => {
    const caughtUp = makeBlueprint({
      ruleGroups: [group("g1", true)],
      shapeRuleGroups: { z: ["g1"] },
    });
    expect(recoilRuleGraphCaughtUp(caughtUp, pending)).toBe(true);
    expect(recoilRuleGraphCaughtUp(recoil, pending)).toBe(false);
  });

  it("keeps live shape data when the persisted snapshot matches Recoil's rule graph", () => {
    const live = makeBlueprint({
      ruleGroups: [group("g1", true)],
      shapeRuleGroups: { z: ["g1"] },
    });
    pendingRuleGraphSnapshotRef.current = makeBlueprint({
      ruleGroups: [group("g1", true)],
      shapeRuleGroups: { old: ["g1"] },
    });
    const resolved = resolveBlueprintRefForEval(live, undefined);
    pendingRuleGraphSnapshotRef.current = null;
    expect(resolved?.shapeRuleGroups?.z).toEqual(["g1"]);
  });
});
