/**
 * REGRESSION: Non-TS annotation rects must resolve the same rule groups regardless of
 * which FILE_URL parent they belong to.
 *
 * History: `resolveAnnotationInheritanceRuleIds` previously looked up
 * `shapeRuleGroups[fileId]` on the FILE_URL parent. Primary and secondary FILE_URL shapes
 * could drift (e.g. primary had 7 groups, others had 2), so relation badges and fills
 * silently missed groups on non-primary pages.
 *
 * LOCK: resolution must come from `blueprint.ruleGroups` (no-tag, enabled) +
 * `getBundleBulkApplyRuleGroupIds` only — never from FILE_URL `shapeRuleGroups`.
 */

import { describe, expect, it, vi } from "vitest";
import type { BlueprintDefinition, RuleBundle, RuleGroup } from "../Blueprint/typings";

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
  inheritDiagramAnnotationShapeRuleGroups,
  resolveAnnotationInheritanceRuleIds,
} from "../Blueprint/utils/getBulkRuleGroupIds";

function makeBlueprint(overrides: {
  ornateShapes?: unknown[];
  shapeRuleGroups?: Record<string, string[]>;
  ruleGroups?: RuleGroup[];
  ruleBundles?: RuleBundle[];
}): BlueprintDefinition {
  return {
    ornateShapes: (overrides.ornateShapes ?? []) as BlueprintDefinition["ornateShapes"],
    shapeRuleGroups: overrides.shapeRuleGroups ?? {},
    ruleGroups: overrides.ruleGroups ?? [],
    ruleBundles: overrides.ruleBundles ?? [],
  } as BlueprintDefinition;
}

function noTagGroup(id: string, enabled = true): RuleGroup {
  return { id, rules: [], enabled } as unknown as RuleGroup;
}

function taggedGroup(id: string, tags: string[]): RuleGroup {
  return { id, rules: [], enabled: true, tags } as unknown as RuleGroup;
}

describe("resolveAnnotationInheritanceRuleIds — direct blueprint resolution", () => {
  it("returns the same no-tag groups for any FILE_URL parent id", () => {
    const groups = ["rg-1", "rg-2", "rg-3"].map((id) => noTagGroup(id));
    const blueprint = makeBlueprint({
      shapeRuleGroups: {
        "file-primary": ["rg-1", "rg-2", "rg-3", "rg-4", "rg-5", "rg-6", "rg-7"],
        "file-secondary": ["rg-1", "rg-2"],
      },
      ruleGroups: groups,
    });

    const fromPrimary = resolveAnnotationInheritanceRuleIds(blueprint, "file-primary");
    const fromSecondary = resolveAnnotationInheritanceRuleIds(blueprint, "file-secondary");
    const fromUnknown = resolveAnnotationInheritanceRuleIds(blueprint, "file-does-not-exist");

    expect(fromPrimary).toEqual(["rg-1", "rg-2", "rg-3"]);
    expect(fromSecondary).toEqual(fromPrimary);
    expect(fromUnknown).toEqual(fromPrimary);
  });

  it("does not read shapeRuleGroups on FILE_URL shapes", () => {
    const blueprint = makeBlueprint({
      shapeRuleGroups: {
        "file-1": ["rg-only-on-file-url"],
      },
      ruleGroups: [noTagGroup("rg-from-blueprint")],
    });

    expect(resolveAnnotationInheritanceRuleIds(blueprint, "file-1")).toEqual(["rg-from-blueprint"]);
  });

  it("excludes tagged (TS-specific) groups", () => {
    const blueprint = makeBlueprint({
      ruleGroups: [noTagGroup("rg-asset"), taggedGroup("rg-ts", ["ts-ext-1"])],
    });

    expect(resolveAnnotationInheritanceRuleIds(blueprint, "file-1")).toEqual(["rg-asset"]);
  });

  it("includes disabled no-tag groups (D1 pattern: all groups disabled on load, downstream handles enabled)", () => {
    const blueprint = makeBlueprint({
      ruleGroups: [noTagGroup("rg-on", true), noTagGroup("rg-off", false)],
    });

    expect(resolveAnnotationInheritanceRuleIds(blueprint, "file-1")).toEqual(["rg-on", "rg-off"]);
  });

  it("includes enabled groups from bulkApply bundles", () => {
    const blueprint = makeBlueprint({
      ruleGroups: [noTagGroup("rg-direct"), noTagGroup("rg-bundle")],
      ruleBundles: [
        {
          id: "bundle-1",
          ruleGroupIds: ["rg-bundle"],
          bulkApply: true,
          enabled: true,
        } as RuleBundle,
      ],
    });

    expect(resolveAnnotationInheritanceRuleIds(blueprint, "file-1")).toEqual([
      "rg-direct",
      "rg-bundle",
    ]);
  });
});

describe("inheritDiagramAnnotationShapeRuleGroups — multi-file parity", () => {
  it("assigns the same inherited groups to asset annotation rects on different FILE_URL pages", () => {
    const filePrimaryId = "file-primary";
    const fileSecondaryId = "file-secondary";
    const rectPrimaryId = "rect-primary";
    const rectSecondaryId = "rect-secondary";

    const blueprint = makeBlueprint({
      ornateShapes: [
        {
          attrs: { id: filePrimaryId, type: "FILE_URL" },
          children: [
            {
              attrs: {
                id: rectPrimaryId,
                parentFileId: filePrimaryId,
                coreAssetExternalId: "asset-1",
              },
            },
          ],
        },
        {
          attrs: { id: fileSecondaryId, type: "FILE_URL" },
          children: [
            {
              attrs: {
                id: rectSecondaryId,
                parentFileId: fileSecondaryId,
                coreAssetExternalId: "asset-2",
              },
            },
          ],
        },
      ],
      shapeRuleGroups: {
        [filePrimaryId]: ["rg-1", "rg-2", "rg-3", "rg-4", "rg-5", "rg-6", "rg-7"],
        [fileSecondaryId]: ["rg-1", "rg-2"],
      },
      ruleGroups: ["rg-1", "rg-2", "rg-3", "rg-4", "rg-5", "rg-6", "rg-7"].map((id) =>
        noTagGroup(id)
      ),
    });

    const result = inheritDiagramAnnotationShapeRuleGroups(blueprint);

    const expected = ["rg-1", "rg-2", "rg-3", "rg-4", "rg-5", "rg-6", "rg-7"];
    expect(result[rectPrimaryId]).toEqual(expected);
    expect(result[rectSecondaryId]).toEqual(expected);
  });
});
