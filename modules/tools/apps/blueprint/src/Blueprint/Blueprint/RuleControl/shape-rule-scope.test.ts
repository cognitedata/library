import { LIBRARY_SCOPE_REASON } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import type { PropertyBinding, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  LAST_RESOURCE_REASON,
  applicableGroupsForShape,
  libraryScopeBlockedReason,
  shapeGroupScopeAction,
} from "./shape-rule-scope";

const ASSET_VIEW = { space: "sp", view: "Pump", version: "v1" };
const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
const kinds = new Map([
  ["sp:Pump/v1", "asset" as const],
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
]);

const group = (
  id: string,
  views: Array<typeof ASSET_VIEW>,
  tags?: string[],
  extra: Partial<RuleGroup> = {}
): RuleGroup =>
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
    ...extra,
  }) as unknown as RuleGroup;

const ts1 = { kind: "timeseries" as const, externalId: "ts-1" };
const bulk: RuleBundle[] = [
  { id: "b", name: "b", ruleGroupIds: ["g-bulk"], enabled: true, bulkApply: true },
];

describe("shapeGroupScopeAction", () => {
  it("takes a linked shape's resource out of a specific scope", () => {
    expect(
      shapeGroupScopeAction(group("g", [TS_VIEW], ["ts-1", "ts-2"]), ts1, ["chip"], {
        isSuperUser: false,
      })
    ).toEqual({ type: "remove", edit: { groupId: "g", tags: ["ts-2"] } });
  });

  it("says a group scoped to all applies to all, instead of offering removal", () => {
    expect(
      shapeGroupScopeAction(group("g", [TS_VIEW]), ts1, ["chip"], { isSuperUser: false })
    ).toEqual({ type: "all", label: "Applies to all time series" });
    expect(
      shapeGroupScopeAction(group("g-bulk", [TS_VIEW], ["ts-1"]), ts1, ["chip"], {
        bundles: bulk,
        isSuperUser: false,
      })
    ).toEqual({ type: "all", label: "Applies to all time series" });
  });

  it("won't take out the last resource: no tags would mean all", () => {
    expect(
      shapeGroupScopeAction(group("g", [TS_VIEW], ["ts-1"]), ts1, ["chip"], { isSuperUser: false })
    ).toEqual({ type: "blocked", reason: LAST_RESOURCE_REASON });
  });

  it("blocks a library group for everyone: its scope is changed in the Rule Library", () => {
    const lib = group("g", [TS_VIEW], ["ts-1", "ts-2"], { isGlobal: true });
    for (const isSuperUser of [false, true]) {
      expect(shapeGroupScopeAction(lib, ts1, ["chip"], { isSuperUser })).toEqual({
        type: "blocked",
        reason: LIBRARY_SCOPE_REASON,
      });
    }
    expect(libraryScopeBlockedReason({ isGlobal: false })).toBeUndefined();
  });

  it("removes an unlinked shape's explicit assignment under each of its keys", () => {
    expect(
      shapeGroupScopeAction(group("g", [TS_VIEW]), undefined, ["k1", "k2"], { isSuperUser: false })
    ).toEqual({ type: "remove", edit: { groupId: "g", removeExplicit: ["k1", "k2"] } });
  });

  it("offers nothing when the group reaches the shape some other way", () => {
    expect(
      shapeGroupScopeAction(group("g", [TS_VIEW], ["ts-9"]), ts1, ["chip"], { isSuperUser: false })
    ).toEqual({ type: "none" });
  });
});

describe("applicableGroupsForShape", () => {
  const groups = [
    group("g-ts", [TS_VIEW], ["ts-2"]),
    group("g-ts-all", [TS_VIEW]),
    group("g-asset", [ASSET_VIEW], ["pump-1"]),
    group("g-has", [TS_VIEW], ["ts-1"]),
    group("g-bulk", [TS_VIEW], ["ts-3"]),
    group("g-lib", [TS_VIEW], ["ts-4"], { isGlobal: true }),
  ];

  it("offers groups for the shape's kind that don't reach it yet, adding its resource", () => {
    const out = applicableGroupsForShape(groups, ts1, "chip", ["g-has"], {
      bundles: bulk,
      kinds,
      isSuperUser: false,
    });
    expect(out).toEqual([
      { group: groups[0], edit: { groupId: "g-ts", tags: ["ts-1", "ts-2"] } },
      { group: groups[5], blockedReason: LIBRARY_SCOPE_REASON },
    ]);
  });

  it("never adds to a library group here, superuser or not", () => {
    const out = applicableGroupsForShape([groups[5]!], ts1, "chip", [], {
      kinds,
      isSuperUser: true,
    });
    expect(out).toEqual([{ group: groups[5], blockedReason: LIBRARY_SCOPE_REASON }]);
  });

  it("assigns an unlinked shape explicitly to any group it doesn't hold", () => {
    const out = applicableGroupsForShape(groups.slice(0, 3), undefined, "free-rect", ["g-ts"], {
      kinds,
      isSuperUser: false,
    });
    expect(out.map((entry) => entry.edit)).toEqual([
      { groupId: "g-ts-all", addExplicit: ["free-rect"] },
      { groupId: "g-asset", addExplicit: ["free-rect"] },
    ]);
  });
});
