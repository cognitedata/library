/**
 * REGRESSION: Asset-scoped rule groups must not bleed to all annotation rects via inheritance.
 *
 * History: "this shape" scoped groups on asset-linked annotation rects were no-tag, so
 * `resolveAnnotationInheritanceRuleIds` included them and `inheritDiagramAnnotationShapeRuleGroups`
 * mass-applied them to every asset-linked rect without persisted edges.
 *
 * LOCK: asset-scoped groups carry the asset externalId in `tags[]`, are excluded from
 * inheritance, and are assigned at explode time to shapes with matching `coreAssetExternalId`.
 */

import { describe, expect, it, vi } from "vitest";
import type { BlueprintDefinition, RuleGroup } from "../Blueprint/typings";

// Ornate drags in Konva canvas dependencies; a simple recursive flattener runs cleanly in happy-dom.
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

import {
  collectDiagramAnnotationRectIdsForSkip,
  resolveAnnotationShapeRuleGroupsOnAdd,
} from "../Blueprint/utils/getBulkRuleGroupIds";

function noTagGroup(id: string): RuleGroup {
  return { id, rules: [], enabled: true } as unknown as RuleGroup;
}

function taggedGroup(id: string, tags: string[]): RuleGroup {
  return { id, rules: [], enabled: true, tags } as unknown as RuleGroup;
}

describe("collectDiagramAnnotationRectIdsForSkip — asset-linked rects", () => {
  it("does NOT skip asset-linked annotation rects (edges must persist)", () => {
    const skip = collectDiagramAnnotationRectIdsForSkip([
      {
        attrs: {
          id: "annot-asset",
          parentFileId: "file-1",
          coreAssetExternalId: "asset-pump-01",
        },
      },
      {
        attrs: {
          id: "annot-plain",
          parentFileId: "file-1",
        },
      },
    ]);
    expect(skip.has("annot-asset")).toBe(false);
    expect(skip.has("annot-plain")).toBe(true);
  });
});

describe("resolveAnnotationShapeRuleGroupsOnAdd — explode-time assignment", () => {
  it("assigns asset-tagged groups to shapes with matching coreAssetExternalId", () => {
    const blueprint = {
      ruleGroups: [noTagGroup("rg-global"), taggedGroup("rg-asset-scoped", ["asset-pump-01"])],
      ruleBundles: [],
    } as unknown as BlueprintDefinition;

    const forPump = resolveAnnotationShapeRuleGroupsOnAdd(blueprint, "file-1", {
      coreAssetExternalId: "asset-pump-01",
    });
    expect(forPump).toContain("rg-global");
    expect(forPump).toContain("rg-asset-scoped");

    const forOther = resolveAnnotationShapeRuleGroupsOnAdd(blueprint, "file-1", {
      coreAssetExternalId: "asset-other",
    });
    expect(forOther).toContain("rg-global");
    expect(forOther).not.toContain("rg-asset-scoped");
  });
});
