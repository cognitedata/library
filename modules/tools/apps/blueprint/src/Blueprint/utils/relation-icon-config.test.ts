import type { RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";

import {
  buildPropertyBindingsByGroupId,
  extractRelationBadgeConfig,
  filterRelationRuleOutputs,
  groupRelationOutputsByRuleGroup,
  resolvePropertyBindingsForBadges,
} from "./relation-icon-config";

const relationBinding = {
  space: "s",
  view: "v",
  version: "v1",
  property: "workOrders",
  extractor: "CURRENT_VALUE" as const,
  relationType: "reverse_direct" as const,
  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
  relationLinkProperty: "asset",
};

describe("buildPropertyBindingsByGroupId", () => {
  it("maps rule group ids to flattened property bindings", () => {
    const groups: RuleGroup[] = [
      {
        id: "g1",
        name: "Group",
        rules: [
          {
            id: "r1",
            type: "expression",
            expression: "true",
            output: {},
            propertyBinding: [relationBinding],
          },
        ],
      },
    ];
    const map = buildPropertyBindingsByGroupId(groups);
    expect(map.get("g1")).toEqual([relationBinding]);
  });

  it("returns empty map for undefined groups and groups without bindings", () => {
    expect(buildPropertyBindingsByGroupId(undefined).size).toBe(0);
    expect(
      buildPropertyBindingsByGroupId([
        { id: "empty-rules", name: "Empty", rules: [] },
        {
          id: "no-bindings",
          name: "No bindings",
          rules: [{ id: "r1", type: "expression", expression: "true", output: {} }],
        },
      ]).size
    ).toBe(0);
  });
});

describe("resolvePropertyBindingsForBadges", () => {
  it("replaces eval bindings when blueprint has relation bindings eval lacks", () => {
    const groups: RuleGroup[] = [
      {
        id: "g1",
        name: "Group",
        rules: [
          {
            id: "r1",
            type: "expression",
            expression: "true",
            output: {},
            propertyBinding: [relationBinding],
          },
        ],
      },
    ];
    const evalBindings = new Map<string, (typeof relationBinding)[]>([["g1", []]]);
    const merged = resolvePropertyBindingsForBadges(evalBindings, groups);
    expect(merged.get("g1")).toEqual([relationBinding]);
  });
});

describe("extractRelationBadgeConfig", () => {
  it("returns warning config for relation errors", () => {
    expect(
      extractRelationBadgeConfig(
        { id: "g1", relationError: { message: "err", view: "v", linkProperty: "p" } },
        [relationBinding]
      )
    ).toEqual({ icon: "warning", fill: "#f87171", showCount: false });
  });

  it("infers briefcase icon for work order relations", () => {
    expect(
      extractRelationBadgeConfig({ id: "g1", fill: "#86efac", relationCount: 3 }, [relationBinding])
    ).toEqual({ icon: "briefcase", fill: "#86efac", showCount: true, count: 3 });
  });

  it("infers bell and flag icons from property names", () => {
    expect(
      extractRelationBadgeConfig({ id: "g1", relationCount: 1 }, [
        { ...relationBinding, property: "notifications" },
      ])
    ).toMatchObject({ icon: "bell" });
    expect(
      extractRelationBadgeConfig({ id: "g1", relationCount: 1 }, [
        { ...relationBinding, property: "openIssues" },
      ])
    ).toMatchObject({ icon: "flag" });
  });

  it("uses neutral fill and count fallback when expression did not fire", () => {
    expect(extractRelationBadgeConfig({ id: "g1" }, [relationBinding])).toMatchObject({
      fill: "#94a3b8",
      count: 0,
    });
    expect(extractRelationBadgeConfig({ id: "g1", fill: "#f00" }, [relationBinding])).toMatchObject(
      {
        count: 1,
      }
    );
  });
});

describe("groupRelationOutputsByRuleGroup", () => {
  it("groups outputs with relation bindings", () => {
    const outputs: RuleOutput[] = [{ id: "g1", fill: "#fff", relationCount: 2 }];
    const bindings = new Map([["g1", [relationBinding]]]);
    const configs = groupRelationOutputsByRuleGroup(outputs, bindings);
    expect(configs.get("g1")).toMatchObject({ showCount: true, count: 2 });
  });
});

describe("filterRelationRuleOutputs", () => {
  it("synthesizes binding when relationError is present", () => {
    const outputs: RuleOutput[] = [
      { id: "g1", relationError: { message: "err", view: "WorkOrder", linkProperty: "asset" } },
    ];
    const entries = filterRelationRuleOutputs(outputs, new Map());
    expect(entries).toHaveLength(1);
    expect(entries[0]?.binding.relationType).toBe("reverse_direct");
  });
});
