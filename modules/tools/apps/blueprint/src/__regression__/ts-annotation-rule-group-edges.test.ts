/**
 * REGRESSION: TS-linked annotation rects must have their shape.hasRuleGroup edges persisted,
 * not skipped in favour of FILE_URL parent inheritance.
 *
 * History: repeatedly broken then fixed.  The root cause each time is that
 * `collectDiagramAnnotationRectIdsForSkip` (blueprint-dms.service.ts) widens its
 * skip condition to include TS-linked shapes.  Those shapes carry TS-specific rule
 * groups (tagged by tsExternalId) that cannot be reconstructed from the FILE_URL
 * parent — skipping their edges causes the assignments to be silently lost on reload.
 *
 * Similarly, `inheritDiagramAnnotationShapeRuleGroups` (getBulkRuleGroupIds.ts) must
 * NOT overwrite TS annotation rects with the FILE_URL parent's asset-scoped groups.
 *
 * LOCK: do NOT weaken these tests without explicit user approval.
 */

import { describe, expect, it, vi } from "vitest";
import type { BlueprintDefinition, RuleBundle, RuleGroup } from "../Blueprint/typings";

// flattenOrnateExport lives in ornate.ts which drags in Konva + cogs.js UMD bundles at test time.
// Inline the traversal so the test runs without a full canvas environment.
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
  inheritDiagramAnnotationShapeRuleGroups,
} from "../Blueprint/utils/getBulkRuleGroupIds";

function makeBlueprint(
  ornateShapes: unknown[],
  shapeRuleGroups: Record<string, string[]>,
  ruleGroups: RuleGroup[] = [],
  ruleBundles: RuleBundle[] = []
): Pick<BlueprintDefinition, "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"> {
  return {
    ornateShapes: ornateShapes as BlueprintDefinition["ornateShapes"],
    shapeRuleGroups,
    ruleGroups,
    ruleBundles,
  };
}

describe("inheritDiagramAnnotationShapeRuleGroups — TS annotation rects", () => {
  it("does NOT overwrite an existing TS annotation rect rule-group entry", () => {
    const fileShapeId = "file-1";
    const tsShapeId = "ts-shape-1";
    const tsRuleGroupId = "rg-ts-tagged";
    const fileRuleGroupId = "rg-file-asset";

    const blueprint = makeBlueprint(
      [
        {
          attrs: { id: fileShapeId, type: "FILE_URL" },
          children: [
            {
              attrs: {
                id: tsShapeId,
                parentFileId: fileShapeId,
                coreTimeseriesExternalId: "ts-ext-1",
              },
            },
          ],
        },
      ],
      {
        [fileShapeId]: [fileRuleGroupId],
        [tsShapeId]: [tsRuleGroupId],
      },
      [
        { id: fileRuleGroupId, rules: [], enabled: true } as unknown as RuleGroup,
        { id: tsRuleGroupId, rules: [], enabled: true } as unknown as RuleGroup,
      ]
    );

    const result = inheritDiagramAnnotationShapeRuleGroups(blueprint);

    // TS shape already had a rule group — inheritance must not replace it
    expect(result[tsShapeId]).toEqual([tsRuleGroupId]);
    // FILE_URL shape unchanged
    expect(result[fileShapeId]).toEqual([fileRuleGroupId]);
  });

  it("does NOT inject FILE_URL parent rules onto a TS annotation rect with no prior assignment", () => {
    const fileShapeId = "file-1";
    const tsShapeId = "ts-shape-1";
    const fileRuleGroupId = "rg-file-asset";

    // TS shape has no shapeRuleGroups entry (simulates a missed-edge scenario at load time)
    const blueprint = makeBlueprint(
      [
        {
          attrs: { id: fileShapeId, type: "FILE_URL" },
          children: [
            {
              attrs: {
                id: tsShapeId,
                parentFileId: fileShapeId,
                coreTimeseriesExternalId: "ts-ext-1",
              },
            },
          ],
        },
      ],
      { [fileShapeId]: [fileRuleGroupId] },
      [{ id: fileRuleGroupId, rules: [], enabled: true } as unknown as RuleGroup]
    );

    const result = inheritDiagramAnnotationShapeRuleGroups(blueprint);

    // TS shape must NOT receive the FILE_URL parent's asset-scoped rule group
    expect(result[tsShapeId]).toBeUndefined();
  });

  it("DOES inject FILE_URL parent rules onto an asset annotation rect with no prior assignment", () => {
    const fileShapeId = "file-1";
    const assetShapeId = "asset-shape-1";
    const fileRuleGroupId = "rg-file-asset";

    const blueprint = makeBlueprint(
      [
        {
          attrs: { id: fileShapeId, type: "FILE_URL" },
          children: [
            {
              attrs: {
                id: assetShapeId,
                parentFileId: fileShapeId,
                coreAssetExternalId: "asset-ext-1",
                // no coreTimeseriesExternalId, no parentAssetShapeId → should inherit
              },
            },
          ],
        },
      ],
      { [fileShapeId]: [fileRuleGroupId] },
      [{ id: fileRuleGroupId, rules: [], enabled: true } as unknown as RuleGroup]
    );

    const result = inheritDiagramAnnotationShapeRuleGroups(blueprint);

    // Asset annotation rect with no explicit assignment SHOULD inherit from its FILE_URL parent
    expect(result[assetShapeId]).toEqual([fileRuleGroupId]);
  });
});

// ─── collectDiagramAnnotationRectIdsForSkip ────────────────────────────────────
// Tests the REAL function — not a re-implementation.
// LOCK: the critical guard is !coreTimeseriesExternalId. Do NOT remove or weaken it.
// History: this function has been the root cause of TS rule group edge loss each time
// its skip condition was widened to include TS-linked shapes.

describe("collectDiagramAnnotationRectIdsForSkip", () => {
  it("includes a plain annotation rect (parentFileId set, no TS link)", () => {
    const nodes = [{ attrs: { id: "rect-1", parentFileId: "file-1" } }];
    const result = collectDiagramAnnotationRectIdsForSkip(nodes);
    expect(result.has("rect-1")).toBe(true);
  });

  it("does NOT include a TS-linked annotation rect", () => {
    const nodes = [
      {
        attrs: {
          id: "ts-rect-1",
          parentFileId: "file-1",
          coreTimeseriesExternalId: "ts-ext-abc",
        },
      },
    ];
    const result = collectDiagramAnnotationRectIdsForSkip(nodes);
    expect(result.has("ts-rect-1")).toBe(false);
  });

  it("does NOT include a shape without parentFileId (top-level shape)", () => {
    const nodes = [{ attrs: { id: "shape-1" } }];
    const result = collectDiagramAnnotationRectIdsForSkip(nodes);
    expect(result.has("shape-1")).toBe(false);
  });

  it("does NOT include a shape with parentAssetShapeId", () => {
    const nodes = [
      {
        attrs: {
          id: "sub-shape-1",
          parentFileId: "file-1",
          parentAssetShapeId: "asset-1",
        },
      },
    ];
    const result = collectDiagramAnnotationRectIdsForSkip(nodes);
    expect(result.has("sub-shape-1")).toBe(false);
  });

  it("traverses nested children and collects eligible rects", () => {
    const nodes = [
      {
        attrs: { id: "file-1", type: "FILE_URL" },
        children: [
          { attrs: { id: "rect-child", parentFileId: "file-1" } },
          {
            attrs: {
              id: "ts-child",
              parentFileId: "file-1",
              coreTimeseriesExternalId: "ts-ext-1",
            },
          },
        ],
      },
    ];
    const result = collectDiagramAnnotationRectIdsForSkip(nodes);
    expect(result.has("rect-child")).toBe(true);
    expect(result.has("ts-child")).toBe(false);
    expect(result.has("file-1")).toBe(false);
  });
});
