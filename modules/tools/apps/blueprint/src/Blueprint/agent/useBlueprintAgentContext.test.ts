import { activeBlueprintAtom, pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { readRuleToggles } from "@/Blueprint/utils/rule-toggle-storage";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import { useLayoutEffect, useRef } from "react";
import { useRecoilValue, useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { useBlueprintAgentContext } from "./useBlueprintAgentContext";

function useAgentWithBlueprint(
  blueprint: BlueprintDefinition,
  options: { getLiveOrnateExport?: () => import("@/ornate").OrnateExport } = {}
) {
  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  const seededRef = useRef(false);
  useLayoutEffect(() => {
    if (seededRef.current) return;
    seededRef.current = true;
    setBlueprint(blueprint);
  }, [blueprint, setBlueprint]);
  return {
    ctx: useBlueprintAgentContext(options),
    blueprint: useRecoilValue(activeBlueprintAtom),
  };
}

describe("useBlueprintAgentContext", () => {
  it("returns empty blueprint preamble when no blueprint is loaded", () => {
    const { result } = renderHookWithProviders(() => useBlueprintAgentContext());
    expect(result.current.buildContextPreamble("default")).toContain("No blueprint loaded");
  });

  it("builds preamble for loaded blueprint", () => {
    const blueprint = makeBlueprintDefinition({ name: "Agent BP" });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const text = result.current.ctx.buildContextPreamble("default");
    expect(text).toContain("Agent BP");
  });

  it("createRuleGroup appends a new enabled group", () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    const committed = result.current.ctx.actions.createRuleGroup("Risk", [
      {
        expression: "risk > 1",
        fill: "#ff0000",
        propertyBinding: {
          space: "sp",
          view: "Asset",
          version: "v1",
          property: "risk",
          extractor: "CURRENT_VALUE",
        },
      },
    ]);

    expect(committed?.ruleGroups).toHaveLength(1);
    expect(committed?.ruleGroups?.[0]?.name).toBe("Risk");
    expect(committed?.ruleGroups?.[0]?.enabled).toBe(true);
  });

  it("toggleRuleGroup updates enabled flag", () => {
    const group = makeRuleGroup({ id: "g1", enabled: true });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.toggleRuleGroup("g1", false);
    });

    expect(result.current.blueprint?.ruleGroups?.[0]?.enabled).toBe(false);
  });

  it("assignRuleGroup links group to asset shapes from ornate export", () => {
    const group = makeRuleGroup({ id: "g1" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [
        {
          attrs: { id: "shape-asset", coreAssetExternalId: "asset-1" },
          className: "drawing",
          children: [],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g1", "all_asset_shapes");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["shape-asset"]).toEqual(["g1"]);
  });

  it("assignRuleGroup to all clears the group's tags (scope all) and assigns every shape", () => {
    const group = makeRuleGroup({ id: "g1", tags: ["ts-old"] });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [
        {
          attrs: { id: "chip", coreTimeseriesExternalId: "ts-1" },
          className: "drawing",
          children: [],
        },
        { attrs: { id: "free-rect" }, className: "drawing", children: [] },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g1", "all");
    });

    expect(result.current.blueprint?.ruleGroups?.[0]?.tags ?? []).toEqual([]);
    expect(result.current.blueprint?.shapeRuleGroups).toEqual({
      chip: ["g1"],
      "free-rect": ["g1"],
    });
  });

  it("assignRuleGroup to specific resources writes them as the group's tags", () => {
    const group = makeRuleGroup({ id: "g1" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [
        {
          attrs: { id: "chip", coreTimeseriesExternalId: "ts-1" },
          className: "drawing",
          children: [],
        },
      ],
      shapeRuleGroups: {},
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g1", "specific", [" ts-2 ", "ts-1", "ts-1"]);
    });

    expect(result.current.blueprint?.ruleGroups?.[0]?.tags).toEqual(["ts-1", "ts-2"]);
    // Linked shapes' assignments follow from the scope; the page's upkeep derives them.
    expect(result.current.blueprint?.shapeRuleGroups).toEqual({});
  });

  it("assignRuleGroup to specific with no resources changes nothing (no tags would mean all)", () => {
    const group = makeRuleGroup({ id: "g1", tags: ["ts-1"] });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g1", "specific", ["  "]);
    });

    expect(result.current.blueprint?.ruleGroups?.[0]?.tags).toEqual(["ts-1"]);
  });

  it("unlinkRuleGroup removes group and shape assignments", () => {
    const group = makeRuleGroup({ id: "g1" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.unlinkRuleGroup("g1");
    });

    expect(result.current.blueprint?.ruleGroups).toHaveLength(0);
    expect(result.current.blueprint?.shapeRuleGroups?.["shape-1"]).toBeUndefined();
  });

  it("createRuleBundle appends bundle metadata", () => {
    const blueprint = makeBlueprintDefinition({ ruleBundles: [] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.createRuleBundle("Bundle A", "desc", true, ["g1"]);
    });

    expect(result.current.blueprint?.ruleBundles).toHaveLength(1);
    expect(result.current.blueprint?.ruleBundles?.[0]?.name).toBe("Bundle A");
    expect(result.current.blueprint?.ruleBundles?.[0]?.bulkApply).toBe(true);
  });

  it("assignRuleGroup links group to all timeseries shapes", () => {
    const group = makeRuleGroup({ id: "g-ts" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [
        {
          attrs: { id: "shape-ts", coreTimeseriesExternalId: "ts-1" },
          className: "drawing",
          children: [],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g-ts", "all_timeseries_shapes");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["shape-ts"]).toEqual(["g-ts"]);
  });

  it("createRuleGroup returns undefined when blueprint is not loaded", () => {
    const { result } = renderHookWithProviders(() => useBlueprintAgentContext());
    const committed = result.current.actions.createRuleGroup("Orphan", []);
    expect(committed).toBeUndefined();
  });

  it("updateRule patches expression and fill on an existing rule", () => {
    const group = makeRuleGroup({
      id: "g1",
      rules: [
        {
          id: "r1",
          type: "single",
          expression: "x > 1",
          output: { fill: "#111111" },
          propertyBinding: [],
        },
      ],
    });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.updateRule("g1", 0, {
        expression: "x > 2",
        fill: "#ff0000",
        text: "High",
      });
    });

    const rule = result.current.blueprint?.ruleGroups?.[0]?.rules?.[0];
    expect(rule?.expression).toBe("x > 2");
    expect(rule?.output?.text).toBe("High");
    expect(rule?.output?.fill).toBeDefined();
  });

  it("buildContextPreamble write timeseries scope reports zero TS shapes", () => {
    const blueprint = makeBlueprintDefinition({
      name: "Empty Canvas BP",
      ornateShapes: [],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const text = result.current.ctx.buildContextPreamble("write", "timeseries");
    expect(text).toContain("scoped to Time Series");
    expect(text).toContain("0 TS");
  });

  it("assignRuleGroup no-ops when canvas has no shapes", () => {
    const group = makeRuleGroup({ id: "g-empty" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [],
      shapeRuleGroups: {},
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g-empty", "all");
    });

    expect(result.current.blueprint?.shapeRuleGroups).toEqual({});
  });

  it("assignRuleGroup uses live export when atom canvas is empty", () => {
    const group = makeRuleGroup({ id: "g-live" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [],
    });
    const getLiveOrnateExport = () => [
      {
        attrs: { id: "live-ts", coreTimeseriesExternalId: "ts-live" },
        className: "drawing",
        children: [],
      },
    ];
    const { result } = renderHookWithProviders(() =>
      useAgentWithBlueprint(blueprint, { getLiveOrnateExport })
    );

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g-live", "all_timeseries_shapes");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["live-ts"]).toEqual(["g-live"]);
  });

  it("toggleRuleBundle updates bundle enabled flag", () => {
    const blueprint = makeBlueprintDefinition({
      ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g1"], enabled: true }],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.toggleRuleBundle("b1", false);
    });

    expect(result.current.blueprint?.ruleBundles?.[0]?.enabled).toBe(false);
  });

  it("assignRuleGroup with all target links every shape", () => {
    const group = makeRuleGroup({ id: "g-all" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ornateShapes: [
        {
          attrs: { id: "shape-asset", coreAssetExternalId: "asset-1" },
          className: "drawing",
          children: [],
        },
        {
          attrs: { id: "shape-ts", coreTimeseriesExternalId: "ts-1" },
          className: "drawing",
          children: [],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g-all", "all");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["shape-asset"]).toEqual(["g-all"]);
    expect(result.current.blueprint?.shapeRuleGroups?.["shape-ts"]).toEqual(["g-all"]);
  });

  it("createRuleGroup with relationView applies relation fill normalization", () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [], ruleBundles: [] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    const committed = result.current.ctx.actions.createRuleGroup("Relations", [
      {
        expression: "count > 0",
        fill: "#ff0000",
        propertyBinding: {
          space: "sp",
          view: "Asset",
          version: "v1",
          property: "count",
          extractor: "CURRENT_VALUE",
        },
        relationView: { space: "sp", externalId: "WorkOrder", version: "v1" },
        relationLinkProperty: "asset",
      },
    ]);

    expect(committed?.ruleGroups?.[0]?.rules?.[0]?.propertyBinding?.[0]).toMatchObject({
      relationType: "reverse_direct",
    });
  });

  it("caches default preamble across repeated calls", () => {
    const blueprint = makeBlueprintDefinition({ name: "Cached BP" });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const first = result.current.ctx.buildContextPreamble("default");
    const second = result.current.ctx.buildContextPreamble("default");
    expect(first).toBe(second);
    expect(first).toContain("Cached BP");
  });

  it("createRuleGroup adds new group id to matching bundle by name", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [],
      ruleBundles: [
        { id: "bundle-1", name: "Ops Bundle", ruleGroupIds: ["g-existing"], enabled: true },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    const committed = result.current.ctx.actions.createRuleGroup(
      "New Risk",
      [
        {
          expression: "x > 1",
          fill: "#ff0000",
          propertyBinding: {
            space: "sp",
            view: "Asset",
            version: "v1",
            property: "x",
            extractor: "CURRENT_VALUE",
          },
        },
      ],
      "ops bundle"
    );

    const bundle = committed?.ruleBundles?.[0];
    expect(bundle?.ruleGroupIds).toHaveLength(2);
    expect(bundle?.ruleGroupIds).toContain(committed?.ruleGroups?.[0]?.id);
  });

  it("assignRuleGroup skips shapes without ids and avoids duplicate links", () => {
    const group = makeRuleGroup({ id: "g-dup" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-asset": ["g-dup"] },
      ornateShapes: [
        {
          attrs: { id: "", coreAssetExternalId: "asset-1" },
          className: "Rect",
          children: [],
        },
        {
          attrs: { id: "shape-asset", coreAssetExternalId: "asset-1" },
          className: "Rect",
          children: [],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.assignRuleGroup("g-dup", "all_asset_shapes");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["shape-asset"]).toEqual(["g-dup"]);
  });

  it("unlinkRuleGroup drops shape entries when last assignment is removed", () => {
    const group = makeRuleGroup({ id: "g-only" });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["g-only"], "shape-2": ["g-only", "g-other"] },
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.unlinkRuleGroup("g-only");
    });

    expect(result.current.blueprint?.shapeRuleGroups?.["shape-1"]).toBeUndefined();
    expect(result.current.blueprint?.shapeRuleGroups?.["shape-2"]).toEqual(["g-other"]);
  });

  it("updateRule no-ops when rule index is missing", () => {
    const group = makeRuleGroup({
      id: "g1",
      rules: [
        {
          id: "r1",
          type: "single",
          expression: "x > 1",
          output: { fill: "#111111" },
          propertyBinding: [],
        },
      ],
    });
    const blueprint = makeBlueprintDefinition({ ruleGroups: [group] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.updateRule("g1", 9, { expression: "x > 99" });
    });

    expect(result.current.blueprint?.ruleGroups?.[0]?.rules?.[0]?.expression).toBe("x > 1");
  });

  it("buildContextPreamble report intent bypasses cache and scopes to timeseries", () => {
    const blueprint = makeBlueprintDefinition({
      name: "Report BP",
      ornateShapes: [
        {
          attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-1" },
          className: "Rect",
          children: [],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const text = result.current.ctx.buildContextPreamble("report", "timeseries");
    expect(text).toContain("Report BP");
    expect(text).toContain("1 TS");
  });

  it("createRuleGroup stores relationFilterCondition on reverse-direct rules", () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    const committed = result.current.ctx.actions.createRuleGroup("Filtered", [
      {
        expression: "count > 0",
        fill: "#ff0000",
        propertyBinding: {
          space: "sp",
          view: "Asset",
          version: "v1",
          property: "count",
          extractor: "CURRENT_VALUE",
        },
        relationView: { space: "sp", externalId: "WorkOrder", version: "v1" },
        relationLinkProperty: "asset",
        relationFilterCondition: "status == 'open'",
      },
    ]);

    expect(committed?.ruleGroups?.[0]?.rules?.[0]?.propertyBinding?.[0]).toMatchObject({
      relationFilterCondition: "status == 'open'",
    });
  });

  it("buildContextPreamble write intent rebuilds without cache", () => {
    const blueprint = makeBlueprintDefinition({ name: "Write BP" });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const first = result.current.ctx.buildContextPreamble("write", "asset");
    const second = result.current.ctx.buildContextPreamble("write", "asset");
    expect(first).toContain("Write BP");
    expect(second).toContain("Write BP");
  });

  it("createRuleGroup attaches new group to bundle by case-insensitive name", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Existing", enabled: true, rules: [] }],
      ruleBundles: [
        {
          id: "b1",
          name: "Risk Bundle",
          enabled: true,
          ruleGroupIds: ["g1"],
        },
      ],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.createRuleGroup(
        "Added",
        [
          {
            expression: "x > 0",
            fill: "#00ff00",
            propertyBinding: {
              space: "sp",
              view: "Asset",
              version: "v1",
              property: "x",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
        "risk bundle"
      );
    });

    const bundle = result.current.blueprint?.ruleBundles?.[0];
    expect(bundle?.ruleGroupIds?.length).toBe(2);
  });

  it("createRuleBundle stores bulkApply when enabled", () => {
    const blueprint = makeBlueprintDefinition({ ruleBundles: [] });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.createRuleBundle("Ops", "desc", true, ["g1"]);
    });

    expect(result.current.blueprint?.ruleBundles?.[0]?.bulkApply).toBe(true);
  });

  it("buildContextPreamble caches default intent preamble", () => {
    const blueprint = makeBlueprintDefinition({ name: "Cached BP" });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    const first = result.current.ctx.buildContextPreamble("default", "both");
    const second = result.current.ctx.buildContextPreamble("default", "both");
    expect(first).toBe(second);
    expect(first).toContain("Cached BP");
  });

  it("createRuleGroup leaves bundles unchanged when bundle name does not match", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [],
      ruleBundles: [{ id: "b1", name: "Existing", ruleGroupIds: [], isGlobal: true }],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));
    act(() => {
      result.current.ctx.actions.createRuleGroup(
        "New Group",
        [
          {
            expression: "latest_value > 1",
            fill: "#ff0000",
            propertyBinding: {
              space: "sp",
              view: "v",
              version: "1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
        "Missing Bundle"
      );
    });
    expect(result.current.blueprint?.ruleBundles?.[0]?.ruleGroupIds).toEqual([]);
    expect(result.current.blueprint?.ruleGroups).toHaveLength(1);
  });

  it("toggleRuleBundle cascades to member groups and reconciles hierarchy", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "g1",
          enabled: true,
          rules: [
            {
              id: "r1",
              type: "single",
              expression: "a > 1",
              output: {},
              propertyBinding: [] as any,
              enabled: true,
            },
          ],
        }),
        makeRuleGroup({
          id: "g2",
          enabled: true,
          rules: [
            {
              id: "r2",
              type: "single",
              expression: "a > 2",
              output: {},
              propertyBinding: [] as any,
              enabled: true,
            },
          ],
        }),
      ],
      ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g1", "g2"], enabled: true }],
    });
    const { result } = renderHookWithProviders(() => useAgentWithBlueprint(blueprint));

    act(() => {
      result.current.ctx.actions.toggleRuleBundle("b1", false);
    });

    const bp = result.current.blueprint;
    expect(bp?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(false);
    expect(bp?.ruleGroups?.find((g) => g.id === "g1")?.enabled).toBe(false);
    expect(bp?.ruleGroups?.find((g) => g.id === "g2")?.enabled).toBe(false);

    // Re-enabling cascades on and restores rules
    act(() => {
      result.current.ctx.actions.toggleRuleBundle("b1", true);
    });
    const bpOn = result.current.blueprint;
    expect(bpOn?.ruleBundles?.find((b) => b.id === "b1")?.enabled).toBe(true);
    expect(bpOn?.ruleGroups?.find((g) => g.id === "g1")?.enabled).toBe(true);
    expect(bpOn?.ruleGroups?.find((g) => g.id === "g1")?.rules?.[0]?.enabled).toBe(true);
  });

  describe("the agent's enable and disable are the user's choice: remembered for the next open", () => {
    const user = { uid: "u-1", email: "u@test.com", role: "editor" as const };
    const scope = (blueprintExternalId: string) => ({
      project: "proj",
      userId: "u-1",
      blueprintExternalId,
    });
    const agentBlueprint = () =>
      makeBlueprintDefinition({
        externalId: "bp-agent",
        ruleGroups: [
          makeRuleGroup({
            id: "g1",
            enabled: true,
            rules: [{ id: "r1", type: "single", expression: "a > 1", output: {}, enabled: true }],
          }),
        ],
        ruleBundles: [{ id: "b1", name: "Bundle", ruleGroupIds: ["g1"], enabled: true }],
      });
    const renderAgent = (blueprint: BlueprintDefinition, withUser = true) =>
      renderHookWithProviders(() => useAgentWithBlueprint(blueprint), {
        mockClient: createMockCogniteClient({ project: "proj" }),
        ...(withUser ? { user } : {}),
      });

    beforeEach(() => {
      localStorage.clear();
      pendingRuleGraphSnapshotRef.current = null;
    });
    afterEach(() => {
      pendingRuleGraphSnapshotRef.current = null;
    });

    it("toggleRuleGroup stores the group and Recoil agrees at once", () => {
      const { result } = renderAgent(agentBlueprint());

      act(() => {
        result.current.ctx.actions.toggleRuleGroup("g1", false);
      });

      expect(result.current.blueprint?.ruleGroups?.[0]?.enabled).toBe(false);
      expect(readRuleToggles(scope("bp-agent"))).toMatchObject({
        groups: { g1: false },
        bundles: { b1: false },
      });
    });

    it("toggleRuleBundle stores the bundle, its groups and their rules", () => {
      const { result } = renderAgent(agentBlueprint());

      act(() => {
        result.current.ctx.actions.toggleRuleBundle("b1", false);
      });

      expect(readRuleToggles(scope("bp-agent"))).toMatchObject({
        groups: { g1: false },
        bundles: { b1: false },
      });
      act(() => {
        result.current.ctx.actions.toggleRuleBundle("b1", true);
      });
      expect(readRuleToggles(scope("bp-agent"))).toMatchObject({
        groups: { g1: true },
        bundles: { b1: true },
        rules: { r1: true },
      });
    });

    it("a group the agent creates is on, and remembered as on", () => {
      const { result } = renderAgent(
        makeBlueprintDefinition({ externalId: "bp-agent", ruleGroups: [] })
      );

      const committed = result.current.ctx.actions.createRuleGroup("Risk", [
        {
          expression: "risk > 1",
          fill: "#ff0000",
          propertyBinding: {
            space: "sp",
            view: "Asset",
            version: "v1",
            property: "risk",
            extractor: "CURRENT_VALUE",
          },
        },
      ]);

      const id = committed?.ruleGroups?.[0]?.id ?? "";
      expect(readRuleToggles(scope("bp-agent"))?.groups[id]).toBe(true);
    });

    it("a structural snapshot still waiting for Recoil follows the agent's switch", () => {
      const blueprint = agentBlueprint();
      const { result } = renderAgent(blueprint);
      pendingRuleGraphSnapshotRef.current = { ...blueprint };

      act(() => {
        result.current.ctx.actions.toggleRuleGroup("g1", false);
      });

      expect(pendingRuleGraphSnapshotRef.current?.ruleGroups?.[0]?.enabled).toBe(false);
    });

    it("applies the change but remembers nothing without a signed-in user", () => {
      const { result } = renderAgent(agentBlueprint(), false);

      act(() => {
        result.current.ctx.actions.toggleRuleGroup("g1", false);
      });

      expect(result.current.blueprint?.ruleGroups?.[0]?.enabled).toBe(false);
      expect(localStorage.length).toBe(0);
    });
  });
});
