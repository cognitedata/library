/**
 * REGRESSION: TS rule group assignments and fired-rule display must survive the full
 * import → evaluate → display chain.
 *
 * History: broke twice on 2026-05-18.
 *
 * (1) `fetchGlobalRuleGroupFull` (used in Steps 1/4 of the color-loss fix) was returning
 *     groups without the `tags` field. Tags are a group's scope: a linked shape's groups are
 *     DERIVED from them (`deriveShapeRuleGroups`, rule-targeting.ts). A tagged group must reach
 *     the time series shapes of its series and no others; a group that lost its tags gets them
 *     back from its stored assignments (`applyRuleScope`) instead of spreading to every chip.
 *
 * (2) After the color-loss fix was applied, the sidebar / TS card still showed nothing
 *     because `isAlertingFill` only surfaces red/orange fills (alerting hue range).
 *     If `rule.output.fill` is empty the fill is non-alerting and filtered out. The display path is:
 *       evaluation → RuleOutput.fill → isAlertingFill(fill) → sidebar/TS card alert
 *
 * LOCK: do NOT weaken these tests without explicit user approval.
 */

import { describe, expect, it, vi } from "vitest";
import type { BlueprintDefinition, RuleGroup } from "../Blueprint/typings";

// flattenOrnateExport drags in Konva — inline it.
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

import { isAlertingFill } from "../Blueprint/utils/fill-alert";
import { resolveAssignedRuleGroupIdsForEval } from "../Blueprint/utils/getBulkRuleGroupIds";
import { applyRuleScope, deriveShapeRuleGroups } from "../Blueprint/utils/rule-targeting";
import {
  extractSparklineThresholds,
  normalizeTsCanvasFill,
  pickCanvasWinningRuleOutput,
  selectTsFiredRuleOutputsForDisplay,
} from "../Blueprint/utils/rule-thresholds";

/** Full view references, so rule targeting knows which kind of shape a rule runs on. */
const TS_BINDING = {
  space: "cdf_cdm",
  view: "CogniteTimeSeries",
  version: "v1",
  extractor: "CURRENT_VALUE",
  property: "latest_value",
};
const ASSET_BINDING = {
  space: "cdf_cdm",
  view: "CogniteAsset",
  version: "v1",
  extractor: "METADATA",
  property: "status",
};
const tsGroup = (id: string, tags: string[], extra: Record<string, unknown> = {}) =>
  ({ id, tags, rules: [{ propertyBinding: [TS_BINDING] }], ...extra }) as unknown as RuleGroup;
const assetGroup = (id: string, tags: string[]) =>
  ({ id, tags, rules: [{ propertyBinding: [ASSET_BINDING] }] }) as unknown as RuleGroup;

// ─── isAlertingFill ───────────────────────────────────────────────────────────

describe("isAlertingFill — fill → alerting gate", () => {
  it("returns true for red fill (#ff0000)", () => {
    expect(isAlertingFill("#ff0000")).toBe(true);
  });

  it("returns true for orange fill (#ff8800)", () => {
    expect(isAlertingFill("#ff8800")).toBe(true);
  });

  it("returns false for green fill (#00cc00)", () => {
    expect(isAlertingFill("#00cc00")).toBe(false);
  });

  it("returns false for blue fill (#0066ff)", () => {
    expect(isAlertingFill("#0066ff")).toBe(false);
  });

  it("returns false for empty fill", () => {
    expect(isAlertingFill("")).toBe(false);
  });

  it("returns false for undefined fill", () => {
    expect(isAlertingFill(undefined)).toBe(false);
  });
});

// ─── mergeImportedRuleGroupIdsOntoShapes ─────────────────────────────────────
// Uses the real function from getBulkRuleGroupIds — NOT a re-implementation.
// Shapes use attrs format that matches how Konva exports nodes.

describe("deriveShapeRuleGroups — imported groups reach TS shapes through their tags", () => {
  const tsAttrs = { id: "ts-shape-1", coreTimeseriesExternalId: "ts-ext-abc" };
  const otherTsAttrs = { id: "ts-shape-2", coreTimeseriesExternalId: "ts-ext-other" };
  const assetAttrs = { id: "asset-shape-1", coreAssetExternalId: "asset-1" };
  const plainAttrs = { id: "plain-shape-1" };

  const derive = (
    shapes: Array<Record<string, unknown>>,
    ruleGroups: RuleGroup[],
    shapeRuleGroups: Record<string, string[]> = {}
  ) =>
    deriveShapeRuleGroups(
      {
        ornateShapes: shapes.map((attrs) => ({ attrs })) as BlueprintDefinition["ornateShapes"],
        shapeRuleGroups,
        ruleGroups,
        ruleBundles: [],
      },
      undefined
    );

  it("assigns a tagged group to a TS shape when the tag matches", () => {
    const result = derive([tsAttrs, assetAttrs], [tsGroup("rg-ts", ["ts-ext-abc"])]);
    expect(result["ts-shape-1"]).toEqual(["rg-ts"]);
    expect(result["asset-shape-1"]).toBeUndefined();
  });

  it("does NOT assign a tagged group to a TS shape when the tag does not match", () => {
    const result = derive([tsAttrs], [tsGroup("rg-ts", ["ts-ext-OTHER"])]);
    expect(result["ts-shape-1"]).toBeUndefined();
  });

  it("assigns an untagged time series group to every TS shape", () => {
    const result = derive([tsAttrs, otherTsAttrs, assetAttrs], [tsGroup("rg-ts-all", [])]);
    expect(result["ts-shape-1"]).toEqual(["rg-ts-all"]);
    expect(result["ts-shape-2"]).toEqual(["rg-ts-all"]);
    expect(result["asset-shape-1"]).toBeUndefined();
  });

  it("assigns an untagged asset group to asset shapes, never to TS shapes", () => {
    const result = derive([tsAttrs, assetAttrs], [assetGroup("rg-asset", [])]);
    expect(result["asset-shape-1"]).toEqual(["rg-asset"]);
    expect(result["ts-shape-1"]).toBeUndefined();
  });

  it("keeps an unlinked shape's stored assignments", () => {
    const result = derive([tsAttrs, plainAttrs], [assetGroup("rg-existing", [])], {
      "plain-shape-1": ["rg-existing"],
    });
    expect(result["plain-shape-1"]).toEqual(["rg-existing"]);
  });

  it("lists a group once on a TS shape that already had it", () => {
    const result = derive([tsAttrs], [tsGroup("rg-ts", ["ts-ext-abc"])], {
      "ts-shape-1": ["rg-ts", "rg-ts"],
    });
    expect(result["ts-shape-1"]).toEqual(["rg-ts"]);
  });

  it("gives a group that lost its tags its series back, so it doesn't spread to other chips", () => {
    // History (1): the group came back without tags but is still stored on its own series' chip.
    const blueprint = {
      ornateShapes: [
        { attrs: tsAttrs },
        { attrs: otherTsAttrs },
      ] as unknown as BlueprintDefinition["ornateShapes"],
      shapeRuleGroups: { "ts-shape-1": ["rg-ts"] },
      ruleGroups: [tsGroup("rg-ts", [])],
      ruleBundles: [],
    };
    const scoped = applyRuleScope(blueprint, undefined);
    expect(scoped.repaired).toEqual(["rg-ts"]);
    expect(scoped.ruleGroups?.[0]?.tags).toEqual(["ts-ext-abc"]);
    expect(scoped.shapeRuleGroups).toEqual({ "ts-shape-1": ["rg-ts"] });
  });
});
describe("resolveAssignedRuleGroupIdsForEval", () => {
  const explicit = ["rg-ts-tagged"];
  const bulk = ["rg-bulk-1", "rg-bulk-2"];

  it("TS shapes get explicit assignments only (no bulk bleed)", () => {
    expect(resolveAssignedRuleGroupIdsForEval(explicit, bulk, { isTimeseriesShape: true })).toEqual(
      ["rg-ts-tagged"]
    );
  });

  it("asset shapes get explicit plus bulk-apply groups", () => {
    const result = resolveAssignedRuleGroupIdsForEval(explicit, bulk, {
      isTimeseriesShape: false,
    });
    expect(result).toContain("rg-ts-tagged");
    expect(result).toContain("rg-bulk-1");
    expect(result).toContain("rg-bulk-2");
  });
});

// ─── mergeTagMatchedRuleGroupsForTsShape ──────────────────────────────────────

describe("selectTsFiredRuleOutputsForDisplay — TS card applied rules", () => {
  const groupId = "rg-ts";
  const shapeId = "ts-shape-1";
  const tsExtId = "ts-ext-abc";
  const expression = "latest_value > 100";

  const group = tsGroup(groupId, [tsExtId], {
    name: "High pressure alarm",
    enabled: true,
    rules: [
      {
        id: "r1",
        type: "single",
        expression,
        output: { fill: "#ff0000" },
        propertyBinding: [TS_BINDING],
      },
    ],
  });

  /** The blueprint as the app holds it: the chip's assignments derived from scope. */
  const derived = (ruleGroups: RuleGroup[]) => {
    const base = {
      ornateShapes: [
        { attrs: { id: shapeId, coreTimeseriesExternalId: tsExtId } },
      ] as unknown as BlueprintDefinition["ornateShapes"],
      shapeRuleGroups: {},
      ruleGroups,
      ruleBundles: [],
    };
    return { ...base, shapeRuleGroups: deriveShapeRuleGroups(base, undefined) };
  };

  it("returns the output when the group applies to the series", () => {
    const ruleOutputs = [{ id: groupId, expression, fill: "#ff0000" }];
    const result = selectTsFiredRuleOutputsForDisplay(
      derived([group]),
      shapeId,
      tsExtId,
      ruleOutputs
    );
    expect(result).toHaveLength(1);
    expect(result[0]?.fill).toBe("#ff0000");
  });

  it("shows any output evaluation produced for an applied group, not only numeric thresholds", () => {
    const ruleOutputs = [{ id: groupId, expression: 'latest_value == "TRIP"', fill: "#ff8800" }];
    const result = selectTsFiredRuleOutputsForDisplay(
      derived([group]),
      shapeId,
      tsExtId,
      ruleOutputs
    );
    expect(result.map((o) => o.fill)).toEqual(["#ff8800"]);
  });

  it("shows an untagged (all time series) group's fired rule on the chip", () => {
    const untagged = { ...group, tags: [] } as RuleGroup;
    const ruleOutputs = [{ id: groupId, expression, fill: "#ff0000" }];
    const result = selectTsFiredRuleOutputsForDisplay(
      derived([untagged]),
      shapeId,
      tsExtId,
      ruleOutputs
    );
    expect(result).toHaveLength(1);
  });

  it("never shows a group tagged for another series, even when an output names it", () => {
    const foreign = { ...group, tags: ["ts-ext-OTHER"] } as RuleGroup;
    const ruleOutputs = [{ id: groupId, expression, fill: "#ff0000" }];
    const result = selectTsFiredRuleOutputsForDisplay(
      derived([foreign]),
      shapeId,
      tsExtId,
      ruleOutputs
    );
    expect(result).toHaveLength(0);
  });

  it("skips groups with enabled === false (post D1 load state)", () => {
    const ruleOutputs = [{ id: groupId, expression, fill: "#ff0000" }];
    const result = selectTsFiredRuleOutputsForDisplay(
      derived([{ ...group, enabled: false } as RuleGroup]),
      shapeId,
      tsExtId,
      ruleOutputs
    );
    expect(result).toHaveLength(0);
  });

  it("returns nothing when ruleOutputs is empty (evaluation suppressed)", () => {
    const result = selectTsFiredRuleOutputsForDisplay(derived([group]), shapeId, tsExtId, []);
    expect(result).toHaveLength(0);
  });
});
describe("pickCanvasWinningRuleOutput — matches canvas Object.assign order", () => {
  it("returns the last fired output in evaluation order, not lowest priority", () => {
    const ruleOutputs = [
      { id: "rg-b", expression: "latest_value < 50", fill: "#ff0000" },
      { id: "rg-a", expression: "latest_value < 100", fill: "#ff8800" },
    ];
    expect(pickCanvasWinningRuleOutput(ruleOutputs)?.id).toBe("rg-a");
  });

  it("skips default transparent fills", () => {
    const ruleOutputs = [
      { id: "rg-a", fill: "rgba(255,255,255, 0.8)" },
      { id: "rg-b", fill: "#ff0000" },
    ];
    expect(pickCanvasWinningRuleOutput(ruleOutputs)?.id).toBe("rg-b");
  });
});

describe("normalizeTsCanvasFill", () => {
  it("converts rgba to rgb for TS display swatches", () => {
    expect(normalizeTsCanvasFill("rgba(255, 0, 0, 0.5)")).toBe("rgb(255,0,0)");
  });
});

describe("extractSparklineThresholds — canvas-winning rule threshold", () => {
  const shapeId = "ts-shape-1";
  const blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups"> = {
    ruleGroups: [
      {
        id: "rg-win",
        enabled: true,
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "latest_value < 100",
            output: { fill: "#ff0000" },
            propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
          },
        ],
      } as unknown as RuleGroup,
    ],
    shapeRuleGroups: {},
  };

  it("draws threshold for the canvas-winning rule even when not in shapeRuleGroups", () => {
    const ruleOutputs = [{ id: "rg-win", expression: "latest_value < 100", fill: "#ff0000" }];
    const thresholds = extractSparklineThresholds(
      blueprint as BlueprintDefinition,
      shapeId,
      ruleOutputs,
      "ts-ext"
    );
    expect(thresholds).toHaveLength(1);
    expect(thresholds[0]?.value).toBe(100);
    // Neutral reference line — rule fill is shown on the canvas shape and TS card reading, not on the chart line
    expect(thresholds[0]?.color).toBe("#000000");
  });
});

describe("selectTsFiredRuleOutputsForDisplay — all applied rules", () => {
  const shapeId = "ts-shape-1";
  const tsExtId = "ts-ext-abc";
  const expression1 = "latest_value > 10";
  const expression2 = "latest_value < 100";
  const blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups"> = {
    ruleGroups: [
      {
        id: "rg-1",
        enabled: true,
        displayOrder: 0,
        tags: [tsExtId],
        rules: [
          {
            type: "single",
            priority: 1,
            expression: expression1,
            propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
          },
        ],
      } as unknown as RuleGroup,
      {
        id: "rg-2",
        enabled: true,
        displayOrder: 1,
        tags: [tsExtId],
        rules: [
          {
            type: "single",
            priority: 2,
            expression: expression2,
            propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
          },
        ],
      } as unknown as RuleGroup,
    ],
    // Both groups are tagged with the chip's series, so its derived entry lists both.
    shapeRuleGroups: { [shapeId]: ["rg-1", "rg-2"] },
  };

  it("returns all eligible applied rules with normalized fills", () => {
    const ruleOutputs = [
      { id: "rg-1", expression: expression1, fill: "rgba(34, 197, 94, 0.25)" },
      { id: "rg-2", expression: expression2, fill: "rgba(255, 136, 0, 0.8)" },
    ];
    const result = selectTsFiredRuleOutputsForDisplay(blueprint, shapeId, tsExtId, ruleOutputs);
    expect(result).toHaveLength(2);
    expect(result.map((o) => o.id)).toEqual(["rg-1", "rg-2"]);
    expect(result[0]?.fill).toBe("rgb(34,197,94)");
    expect(result[1]?.fill).toBe("rgb(255,136,0)");
  });

  it("orders by group displayOrder when eval array order differs", () => {
    const ruleOutputs = [
      { id: "rg-2", expression: expression2, fill: "#22c55e" },
      { id: "rg-1", expression: expression1, fill: "#22c55e" },
    ];
    const result = selectTsFiredRuleOutputsForDisplay(blueprint, shapeId, tsExtId, ruleOutputs);
    expect(result.map((o) => o.id)).toEqual(["rg-1", "rg-2"]);
  });
});
