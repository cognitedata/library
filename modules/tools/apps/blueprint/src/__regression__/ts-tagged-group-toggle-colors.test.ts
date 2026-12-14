import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it, vi } from "vitest";

// Ornate drags in Konva canvas dependencies; a light stub keeps this unit test in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

import { deriveShapeRuleGroups } from "@/Blueprint/utils/rule-targeting";
import { pickTsFirstAppliedRuleOutput } from "@/Blueprint/utils/rule-thresholds";

const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
const kinds = new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const]]);

const latestRule = (id: string, expression: string, fill: string) => ({
  id,
  type: "single" as const,
  expression,
  output: { fill },
  propertyBinding: [{ ...TS_VIEW, property: "latest_value", extractor: "CURRENT_VALUE" }],
});

/**
 * Scope is the group's tags: a tagged group applies to its own series, an untagged group to every
 * time series. Switching a group on or off never changes which shapes it applies to, so a chip
 * colours the same after a toggle as after a reload.
 */
describe("REGRESSION: time series rule scope is the same after a toggle and after a reload", () => {
  const taggedGroup = {
    id: "rg-tagged",
    name: "Critical - Tagged Group",
    enabled: true,
    tags: ["TS.TAGGED.1"],
    rules: [
      latestRule("r-above", "latest_value > 10", "#ef4444"),
      latestRule("r-below", "latest_value <= 10", "#22c55e"),
    ],
  } as unknown as RuleGroup;

  const untaggedGroup = {
    id: "rg-untagged",
    name: "Latest value above 5",
    enabled: true,
    tags: [],
    rules: [latestRule("r-untagged-above", "latest_value > 5", "#ef4444")],
  } as unknown as RuleGroup;

  const blueprint = (groups: RuleGroup[], shapeRuleGroups: Record<string, string[]> = {}) =>
    ({
      ruleGroups: groups,
      ruleBundles: [],
      ornateShapes: [
        { attrs: { id: "shape-1", coreTimeseriesExternalId: "TS.TAGGED.1" } },
        { attrs: { id: "shape-2", coreTimeseriesExternalId: "TS.OTHER.2" } },
      ],
      shapeRuleGroups,
    }) as unknown as BlueprintDefinition;

  it("a tagged group applies only to its own series; an untagged group to every series", () => {
    expect(deriveShapeRuleGroups(blueprint([taggedGroup, untaggedGroup]), kinds)).toEqual({
      "shape-1": ["rg-tagged", "rg-untagged"],
      "shape-2": ["rg-untagged"],
    });
  });

  it("switching a group off or on leaves the derived assignments as they are", () => {
    const on = deriveShapeRuleGroups(blueprint([taggedGroup, untaggedGroup]), kinds);
    const off = deriveShapeRuleGroups(
      blueprint([
        { ...taggedGroup, enabled: false },
        { ...untaggedGroup, enabled: false },
      ]),
      kinds
    );
    expect(off).toEqual(on);
  });

  it("stale stored assignments are replaced by the derived ones", () => {
    const dirty = blueprint([taggedGroup, untaggedGroup], {
      "shape-1": ["rg-untagged"],
      "shape-2": ["rg-tagged", "rg-untagged"],
    });
    expect(deriveShapeRuleGroups(dirty, kinds)).toEqual({
      "shape-1": ["rg-tagged", "rg-untagged"],
      "shape-2": ["rg-untagged"],
    });
  });

  it("a chip colours only by the groups that apply to it, from the evaluation's outputs", () => {
    const groups = [taggedGroup, untaggedGroup];
    const derived = blueprint(groups, deriveShapeRuleGroups(blueprint(groups), kinds));
    // An output of a group that doesn't apply to shape-2 (from a stale pass) is not shown.
    const outputs = [{ id: "rg-tagged", expression: "latest_value <= 10", fill: "#22c55e" }];
    expect(pickTsFirstAppliedRuleOutput(derived, "shape-2", "TS.OTHER.2", outputs)).toBeUndefined();
    expect(pickTsFirstAppliedRuleOutput(derived, "shape-1", "TS.TAGGED.1", outputs)?.fill).toBe(
      "#22c55e"
    );
  });
});
