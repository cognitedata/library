import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  type RuleGroupScopeDraft,
  type ScopeCanvasShape,
  addShapesToScopeDraft,
  allScopeLabel,
  applyScopeDraftToGroup,
  scopeDraftFromGroup,
  scopeKindsOfGroup,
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

describe("scope-draft", () => {
  it("scopeKindsOfGroup and allScopeLabel reflect rule binding kinds", () => {
    expect(scopeKindsOfGroup(group("g", [TS_VIEW]), kinds)).toEqual(["timeseries"]);
    expect(scopeKindsOfGroup(group("g", [ASSET_VIEW, TS_VIEW]), kinds)).toEqual([
      "asset",
      "timeseries",
    ]);
    expect(allScopeLabel(["asset"])).toBe("All assets");
    expect(allScopeLabel(["timeseries"])).toBe("All time series");
  });

  it("opens untagged as All, tagged as Specific, and picks up explicit unlinked shapes", () => {
    expect(scopeDraftFromGroup(group("g", [TS_VIEW]))).toEqual(draft());
    const shapes = [tsShape("chip-1", "ts-1", "Flow 1"), plain("box")];
    const opened = scopeDraftFromGroup(group("g", [TS_VIEW], ["ts-1"]), {
      shapes,
      shapeRuleGroups: { box: ["g"], "chip-1": ["g"] },
    });
    expect(opened.mode).toBe("specific");
    expect(opened.unlinkedShapeKeys).toEqual(["box"]);
  });

  it("round-trips specific shapes through applyScopeDraftToGroup and scopeDraftFromGroup", () => {
    const shapes = [tsShape("chip-1", "ts-1", "Flow 1"), assetShape("box-1", "pump-1", "Pump 1")];
    const saved = applyScopeDraftToGroup(
      group("g", [TS_VIEW, ASSET_VIEW]),
      addShapesToScopeDraft(draft(), shapes)
    );
    expect(saved.tags).toEqual(["pump-1", "ts-1"]);
    const reopened = scopeDraftFromGroup(JSON.parse(JSON.stringify(saved)), { shapes });
    expect(reopened.mode).toBe("specific");
    expect(reopened.resources.map((r) => r.externalId)).toEqual(["pump-1", "ts-1"]);
  });
});
