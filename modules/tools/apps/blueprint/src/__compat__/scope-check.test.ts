import type { RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  checkBlueprintScope,
  deleteCategory,
  renderScopeCheckMarkdown,
  storedPropertiesFromLog,
} from "./scope-check";

const rule = (id: string, bindings: Array<{ view: string; property: string }>) => ({
  id,
  type: "single",
  expression: "x > 1",
  output: { fill: "red" },
  propertyBinding: bindings.map((b) => ({
    space: "sp",
    version: "v1",
    extractor: "CURRENT_VALUE",
    ...b,
  })),
});
const group = (id: string, tags: string[], rules: unknown[]) =>
  ({ id, name: `Group ${id}`, tags, rules }) as unknown as RuleGroup;

describe("deleteCategory", () => {
  it("names the item kinds the save deletes", () => {
    expect(deleteCategory({ instanceType: "edge", externalId: "bp_shrg_s1_g1" })).toBe(
      "shape→group edge"
    );
    expect(deleteCategory({ instanceType: "edge", externalId: "bp_bndlrg_b_g" })).toBe(
      "bundle member edge"
    );
    expect(deleteCategory({ instanceType: "node", externalId: "r1_bind_2" })).toBe("rule binding");
    expect(deleteCategory({ instanceType: "node", externalId: "r1_binding_x" })).toBe(
      "rule binding"
    );
    expect(deleteCategory({ instanceType: "node", externalId: "bp_rgcfg_g1" })).toBe(
      "rule config node"
    );
  });
});

describe("checkBlueprintScope", () => {
  const before = group(
    "g1",
    [],
    [rule("r1", [{ view: "CogniteTimeSeries", property: "latest_value" }])]
  );
  const after = { ...before, tags: ["TS-1"] } as RuleGroup;
  const mixed = group(
    "g2",
    [],
    [
      rule("r2", [
        { view: "Pump", property: "x" },
        { view: "CogniteTimeSeries", property: "latest_value" },
      ]),
    ]
  );

  const check = checkBlueprintScope({
    externalId: "bp",
    name: "Blueprint",
    loaded: { ruleGroups: [before, mixed], shapeRuleGroups: { c1: ["g1"] } },
    reconciled: { ruleGroups: [after, mixed], shapeRuleGroups: { c1: ["g1"], c2: ["g1"] } },
    save: {
      deletes: [{ instanceType: "edge", space: "s", externalId: "bp_shrg_c3_g1" }],
      upserts: [
        {
          instanceType: "node",
          space: "s",
          externalId: "r1_bind_0",
          sources: [
            { source: { externalId: "B", version: "v1" }, properties: { subExtractor: null } },
          ],
        },
      ],
    },
    viewDefinitions: [
      {
        space: "sp",
        externalId: "Pump",
        version: "v1",
        properties: { X: {} },
        implements: [{ space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" }],
      },
    ],
  });

  it("lists recovered tags and changed shape counts", () => {
    expect(check.repairedTags).toEqual([{ groupId: "g1", name: "Group g1", tags: ["TS-1"] }]);
    expect(check.assignmentChanges).toEqual([
      { groupId: "g1", name: "Group g1", before: 1, after: 2 },
    ]);
  });

  it("lists approximate matches and views whose kind differs from their name", () => {
    expect(check.fuzzyBindings).toEqual([
      { groupId: "g2", ruleId: "r2", view: "sp:Pump/v1", property: "x", matched: "X" },
    ]);
    expect(check.kindChanges).toEqual([
      { view: "sp:Pump/v1", byName: "asset", byDefinition: "timeseries" },
    ]);
  });

  it("lists what the first save deletes and clears", () => {
    expect(check.deletes).toEqual({ "shape→group edge": 1 });
    expect(check.clears).toEqual([{ externalId: "r1_bind_0", properties: ["subExtractor"] }]);
  });

  it("with the stored values, lists only nulls that replace a stored value", () => {
    const stored = storedPropertiesFromLog([
      {
        result: {
          items: [
            {
              externalId: "bp_shape_a",
              properties: { sp: { "CanvasShape/v3": { stroke: "red", attributes: [], fill: "" } } },
            },
          ],
        },
      },
    ]);
    const withStored = checkBlueprintScope({
      externalId: "bp",
      name: "Blueprint",
      loaded: { ruleGroups: [] },
      reconciled: { ruleGroups: [] },
      save: {
        deletes: [],
        upserts: [
          {
            instanceType: "node",
            space: "s",
            externalId: "bp_shape_a",
            sources: [
              {
                source: { externalId: "CanvasShape", version: "v3" },
                properties: { stroke: null, attributes: null, fill: null, parentShapeId: null },
              },
            ],
          },
        ],
      },
      stored,
    });
    expect(withStored.clears).toEqual([{ externalId: "bp_shape_a", properties: ["stroke"] }]);
  });

  it("finds a rule that reads from both an asset and a time series view", () => {
    const byName = checkBlueprintScope({
      externalId: "bp",
      name: "Blueprint",
      loaded: { ruleGroups: [mixed] },
      reconciled: { ruleGroups: [mixed] },
      save: { deletes: [], upserts: [] },
    });
    expect(byName.mixedRules).toEqual([
      { groupId: "g2", ruleId: "r2", views: ["sp:CogniteTimeSeries/v1", "sp:Pump/v1"] },
    ]);
    const markdown = renderScopeCheckMarkdown("test", [byName], false);
    expect(markdown).toContain("Mixed rule (runs nowhere): g2/r2");
    expect(markdown).toContain("View definitions were not given");
  });
});
