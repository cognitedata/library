import { scopeDraftFromAiMeta } from "@/Blueprint/components/RuleGroupModal/ruleGroupAiUtils";
import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { ruleGroupScope, setRuleGroupScope } from "@/Blueprint/utils/rule-targeting";
import { describe, expect, it } from "vitest";
import {
  type RuleGroupScopeDraft,
  SPECIFIC_SCOPE_EMPTY_REASON,
  type ScopeCanvasShape,
  addResourceToScopeDraft,
  addShapesToScopeDraft,
  allScopeLabel,
  applyScopeDraftToGroup,
  isInBulkApplyBundle,
  newGroupScopeDraft,
  resourceDetailsFromShapes,
  scopeChangeFromDraft,
  scopeDraftFromGroup,
  scopeDraftIncompleteReason,
  scopeDraftTags,
  scopeKindsOfGroup,
  scopeShapesFromExport,
  shapeRuleGroupsAfterScopeChange,
  shapesInScopeDraft,
  withExplicitUnlinkedAssignments,
} from "./scope-draft";

const ASSET_VIEW = { space: "sp", view: "Pump", version: "v1" };
const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
const kinds = new Map([
  ["sp:Pump/v1", "asset" as const],
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
]);

const group = (id: string, views: Array<typeof ASSET_VIEW>, tags?: string[]): RuleGroup =>
  ({
    id,
    name: id,
    tags,
    rules: views.map((view, i) => ({
      id: `${id}-r${i}`,
      type: "single",
      expression: "x > 1",
      output: { fill: "red" },
      propertyBinding: [{ ...view, property: "x", extractor: "CURRENT_VALUE" } as PropertyBinding],
    })),
  }) as unknown as RuleGroup;

const tsShape = (key: string, externalId: string, name?: string): ScopeCanvasShape => ({
  key,
  link: { kind: "timeseries", externalId },
  name,
});
const assetShape = (key: string, externalId: string, name?: string): ScopeCanvasShape => ({
  key,
  link: { kind: "asset", externalId },
  name,
});
const plain = (key: string): ScopeCanvasShape => ({ key });

const draft = (over: Partial<RuleGroupScopeDraft> = {}): RuleGroupScopeDraft => ({
  mode: "all",
  resources: [],
  unlinkedShapeKeys: [],
  ...over,
});

describe("scope kinds", () => {
  it("offers only the kinds the group's rules run on", () => {
    expect(scopeKindsOfGroup(group("g", [TS_VIEW]), kinds)).toEqual(["timeseries"]);
    expect(scopeKindsOfGroup(group("g", [ASSET_VIEW]), kinds)).toEqual(["asset"]);
    expect(scopeKindsOfGroup(group("g", [ASSET_VIEW, TS_VIEW]), kinds)).toEqual([
      "asset",
      "timeseries",
    ]);
  });

  it("offers both kinds for a group without rules or before the views' kinds are known", () => {
    expect(scopeKindsOfGroup(group("g", []), kinds)).toEqual(["asset", "timeseries"]);
    expect(scopeKindsOfGroup(group("g", [TS_VIEW]), undefined)).toEqual(["asset", "timeseries"]);
  });

  it("labels All per kind", () => {
    expect(allScopeLabel(["asset"])).toBe("All assets");
    expect(allScopeLabel(["timeseries"])).toBe("All time series");
    expect(allScopeLabel(["asset", "timeseries"])).toBe("All assets and time series");
  });
});

describe("drafts", () => {
  it("opens a group without tags as All, and one with tags as those resources", () => {
    expect(scopeDraftFromGroup(group("g", [TS_VIEW]))).toEqual(draft());
    const shapes = [tsShape("chip-1", "ts-1", "Flow 1")];
    expect(scopeDraftFromGroup(group("g", [TS_VIEW], ["ts-1", "ts-2"]), { shapes })).toEqual({
      mode: "specific",
      resources: [
        { externalId: "ts-1", kind: "timeseries", name: "Flow 1" },
        { externalId: "ts-2" },
      ],
      unlinkedShapeKeys: [],
    });
  });

  it("picks up the unlinked shapes that hold a specific group explicitly", () => {
    const shapes = [tsShape("chip-1", "ts-1"), plain("box"), plain("other")];
    const opened = scopeDraftFromGroup(group("g", [TS_VIEW], ["ts-1"]), {
      shapes,
      // A linked shape's stored entry is derived, not explicit; a shape no longer on the canvas
      // is left out.
      shapeRuleGroups: { box: ["g"], "chip-1": ["g"], other: ["x"], gone: ["g"] },
    });
    expect(opened.unlinkedShapeKeys).toEqual(["box"]);
  });

  it("survives a save and reload as tags", () => {
    const shapes = [tsShape("chip-1", "ts-1", "Flow 1"), assetShape("box-1", "pump-1", "Pump 1")];
    const edited = addShapesToScopeDraft(draft(), shapes);
    const saved = applyScopeDraftToGroup(group("g", [TS_VIEW, ASSET_VIEW]), edited);
    expect(saved.tags).toEqual(["pump-1", "ts-1"]);
    const reopened = scopeDraftFromGroup(JSON.parse(JSON.stringify(saved)), { shapes });
    expect(reopened.mode).toBe("specific");
    expect(reopened.resources.map((r) => r.externalId).sort()).toEqual(["pump-1", "ts-1"]);
    expect(reopened.resources.find((r) => r.externalId === "pump-1")).toMatchObject({
      kind: "asset",
      name: "Pump 1",
    });

    const backToAll = applyScopeDraftToGroup(saved, draft());
    expect(ruleGroupScope(backToAll)).toBe("all");
  });

  it("adds several selected shapes at once: resources for linked ones, keys for unlinked ones", () => {
    const next = addShapesToScopeDraft(draft(), [
      tsShape("chip-1", "ts-1"),
      tsShape("chip-2", "ts-1"),
      assetShape("box-1", "pump-1"),
      plain("free-rect"),
      plain("free-rect"),
    ]);
    expect(next.mode).toBe("specific");
    expect(next.resources.map((r) => r.externalId)).toEqual(["ts-1", "pump-1"]);
    expect(next.unlinkedShapeKeys).toEqual(["free-rect"]);
  });

  it("adds a searched resource once, trimmed", () => {
    const once = addResourceToScopeDraft(draft(), { externalId: " ts-9 ", kind: "timeseries" });
    expect(once.resources).toEqual([{ externalId: "ts-9", kind: "timeseries" }]);
    expect(addResourceToScopeDraft(once, { externalId: "ts-9" }).resources).toHaveLength(1);
    expect(addResourceToScopeDraft(once, { externalId: "  " }).resources).toHaveLength(1);
  });

  it("starts a new group on the selection's resources, or on All without a linked selection", () => {
    expect(newGroupScopeDraft([])).toEqual(draft());
    expect(newGroupScopeDraft([plain("free-rect")])).toEqual(draft());
    expect(newGroupScopeDraft([tsShape("chip-1", "ts-1"), plain("free-rect")])).toEqual({
      mode: "specific",
      resources: [{ externalId: "ts-1", kind: "timeseries", name: undefined }],
      unlinkedShapeKeys: ["free-rect"],
    });
  });

  it("refuses a specific scope with no resources (no tags would mean all)", () => {
    expect(scopeDraftIncompleteReason(draft({ mode: "specific" }))).toBe(
      SPECIFIC_SCOPE_EMPTY_REASON
    );
    expect(
      scopeDraftIncompleteReason(draft({ mode: "specific", unlinkedShapeKeys: ["free-rect"] }))
    ).toBe(SPECIFIC_SCOPE_EMPTY_REASON);
    expect(scopeDraftIncompleteReason(draft())).toBeUndefined();
    expect(scopeDraftTags(draft())).toBe("all");
    expect(scopeDraftTags(draft({ mode: "specific", resources: [{ externalId: "a" }] }))).toEqual([
      "a",
    ]);
  });
});

describe("scope changes", () => {
  it("spreads to every shape only when a group becomes All", () => {
    expect(scopeChangeFromDraft(draft(), undefined)).toEqual({ spreadToAll: true });
    expect(scopeChangeFromDraft(draft(), "specific")).toEqual({ spreadToAll: true });
    expect(scopeChangeFromDraft(draft(), "all")).toEqual({ spreadToAll: false });
    expect(
      scopeChangeFromDraft(
        draft({ mode: "specific", resources: [{ externalId: "a" }], unlinkedShapeKeys: ["k"] }),
        "all"
      )
    ).toEqual({ unlinkedShapeKeys: ["k"] });
  });

  it("sets unlinked shapes' explicit assignments to exactly the kept keys", () => {
    const next = withExplicitUnlinkedAssignments(
      { a: ["g", "x"], b: ["g"], linked: ["g"], c: ["x"] },
      "g",
      ["c", "linked"],
      new Set(["linked"])
    );
    expect(next).toEqual({ a: ["x"], linked: ["g"], c: ["x", "g"] });
  });

  const bp = (
    groups: RuleGroup[],
    shapeRuleGroups: Record<string, string[]> = {}
  ): Pick<BlueprintDefinition, "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"> =>
    ({
      ornateShapes: [
        { attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-1" } },
        { attrs: { id: "chip-2", coreTimeseriesExternalId: "ts-2" } },
        { attrs: { id: "free-rect", type: "RECT" } },
      ],
      shapeRuleGroups,
      ruleGroups: groups,
      ruleBundles: [],
    }) as never;

  it("gives a specific group to its tagged shapes and the explicit unlinked ones", () => {
    const g = group("g", [TS_VIEW], ["ts-1"]);
    const next = shapeRuleGroupsAfterScopeChange(
      bp([g], { "chip-2": ["g"] }),
      "g",
      { unlinkedShapeKeys: ["free-rect"] },
      kinds
    );
    expect(next).toEqual({ "chip-1": ["g"], "free-rect": ["g"] });
  });

  it("gives an All group to every shape, sheets and unlinked ones included", () => {
    const g = group("g", [TS_VIEW]);
    const next = shapeRuleGroupsAfterScopeChange(bp([g]), "g", { spreadToAll: true }, kinds);
    expect(next).toEqual({ "chip-1": ["g"], "chip-2": ["g"], "free-rect": ["g"] });
  });

  it("leaves linked shapes to the page's upkeep until the views' kinds are known", () => {
    const g = group("g", [TS_VIEW], ["ts-1"]);
    const next = shapeRuleGroupsAfterScopeChange(
      bp([g], { "chip-2": ["g"] }),
      "g",
      { unlinkedShapeKeys: [] },
      undefined
    );
    expect(next).toEqual({ "chip-2": ["g"] });
  });
});

describe("live count", () => {
  const shapes = [
    tsShape("chip-1", "ts-1"),
    tsShape("chip-2", "ts-2"),
    assetShape("box-1", "pump-1"),
    plain("free-rect"),
  ];

  it("counts the shapes of the group's kinds for All", () => {
    expect(shapesInScopeDraft(group("g", [TS_VIEW]), draft(), shapes, undefined, kinds)).toEqual([
      "chip-1",
      "chip-2",
    ]);
    expect(shapesInScopeDraft(group("g", [ASSET_VIEW]), draft(), shapes, undefined, kinds)).toEqual(
      ["box-1"]
    );
  });

  it("counts the chosen resources' shapes plus explicit unlinked ones for Specific", () => {
    const specific = draft({
      mode: "specific",
      resources: [{ externalId: "ts-2" }],
      unlinkedShapeKeys: ["free-rect"],
    });
    expect(shapesInScopeDraft(group("g", [TS_VIEW]), specific, shapes, undefined, kinds)).toEqual([
      "chip-2",
      "free-rect",
    ]);
  });

  it("counts every shape for a group in a bulk-apply bundle, whatever its tags", () => {
    const g = group("g", [TS_VIEW], ["ts-1"]);
    const bundles = {
      ruleBundles: [{ id: "b", name: "b", ruleGroupIds: ["g"], enabled: true, bulkApply: true }],
    };
    expect(isInBulkApplyBundle(bundles, "g")).toBe(true);
    expect(isInBulkApplyBundle(bundles, "other")).toBe(false);
    expect(shapesInScopeDraft(g, scopeDraftFromGroup(g), shapes, bundles, kinds).sort()).toEqual([
      "chip-1",
      "chip-2",
    ]);
  });
});

describe("canvas shapes", () => {
  it("reads one shape per key from an export, a linked node winning", () => {
    const shapes = scopeShapesFromExport([
      { attrs: { id: "a" } },
      { attrs: { id: "a", coreAssetExternalId: "pump-1", coreAssetName: "Pump 1" } },
      { attrs: { id: "frame", preventSerialize: true } },
    ] as never);
    expect(shapes).toEqual([
      { key: "a", link: { kind: "asset", externalId: "pump-1" }, name: "Pump 1" },
    ]);
    expect(resourceDetailsFromShapes(shapes).get("pump-1")).toEqual({
      kind: "asset",
      name: "Pump 1",
    });
  });
});

describe("one scope model for every way a group is made", () => {
  // The agent's assign tool, Populate Time Series and import all write `setRuleGroupScope`
  // directly; the modal (AI included) writes the editor's draft. Both must end in the same tags.
  it("writes the same tags for specific resources", () => {
    const g = group("g", [TS_VIEW]);
    const ai = scopeDraftFromAiMeta(draft(), {
      assignTarget: "specific",
      assignResources: ["ts-2", "ts-1"],
    });
    const viaEditor = applyScopeDraftToGroup(g, ai);
    const viaSearch = applyScopeDraftToGroup(
      g,
      addResourceToScopeDraft(addResourceToScopeDraft(draft(), { externalId: "ts-1" }), {
        externalId: " ts-2",
      })
    );
    const direct = setRuleGroupScope(g, [" ts-2 ", "ts-1", "ts-1"]);
    expect(viaEditor.tags).toEqual(["ts-1", "ts-2"]);
    expect(viaSearch.tags).toEqual(direct.tags);
    expect(viaEditor.tags).toEqual(direct.tags);
  });

  it("writes no tags for All, whichever all target the AI named", () => {
    const g = group("g", [TS_VIEW], ["ts-1"]);
    const specific = draft({ mode: "specific", resources: [{ externalId: "ts-1" }] });
    for (const assignTarget of ["all", "all_asset_shapes", "all_timeseries_shapes"] as const) {
      const viaEditor = applyScopeDraftToGroup(g, scopeDraftFromAiMeta(specific, { assignTarget }));
      expect(viaEditor.tags).toEqual(setRuleGroupScope(g, "all").tags);
      expect(ruleGroupScope(viaEditor)).toBe("all");
    }
  });
});
