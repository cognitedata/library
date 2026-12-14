import { makeRule, makeRuleGroup } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";

import { RULE_DETAIL_KEYS } from "./card-field-groups";
import { resolveRuleDetailValues, selectAssignedRuleDetails } from "./rule-detail-values";

const importedGroup = makeRuleGroup({
  id: "rg-import",
  rules: [
    makeRule({
      id: "breach",
      expression: "latest_value > 10",
      output: { fill: "#ef4444" },
      metadata: {
        basis: "Operating limit",
        documentReference: "https://docs.example/limits",
        description: "Discharge pressure",
        component: "Pump seal",
        units: "bar",
      },
    }),
    makeRule({ id: "within", expression: "latest_value <= 10", output: { fill: "#22c55e" } }),
  ],
});

describe("resolveRuleDetailValues", () => {
  it("uses the metadata of the rule that fired", () => {
    expect(
      resolveRuleDetailValues(
        {
          id: "rg-import",
          expression: "latest_value > 10",
          metadata: { basis: "Fired basis", documentReference: "Fired ref" },
        },
        importedGroup
      )
    ).toMatchObject({
      [RULE_DETAIL_KEYS.basis]: "Fired basis",
      [RULE_DETAIL_KEYS.documentReference]: "Fired ref",
    });
  });

  it("falls back to another rule in the same group for a within-range rule", () => {
    expect(
      resolveRuleDetailValues(
        { id: "rg-import", expression: "latest_value <= 10", fill: "#22c55e" },
        importedGroup
      )
    ).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Operating limit",
      [RULE_DETAIL_KEYS.documentReference]: "https://docs.example/limits",
      [RULE_DETAIL_KEYS.description]: "Discharge pressure",
      [RULE_DETAIL_KEYS.component]: "Pump seal",
      [RULE_DETAIL_KEYS.units]: "bar",
    });
  });

  it("gives a within-range rule the details of its own spreadsheet row in a multi-row group", () => {
    const group = makeRuleGroup({
      id: "rg-multi",
      rules: [
        makeRule({
          id: "max-breach",
          expression: "latest_value > 10",
          metadata: { basis: "Max basis", documentReference: "max-ref" },
        }),
        makeRule({ id: "max-within", expression: "latest_value <= 10" }),
        makeRule({
          id: "min-breach",
          expression: "latest_value < 2",
          metadata: { basis: "Min basis", documentReference: "min-ref", units: "bar" },
        }),
        makeRule({ id: "min-within", expression: "latest_value >= 2" }),
        makeRule({
          id: "range-breach",
          expression: "latest_value < 3 || latest_value > 8.5",
          metadata: { basis: "Range basis", component: "Valve" },
        }),
        makeRule({ id: "range-within", expression: "latest_value >= 3 && latest_value <= 8.5" }),
      ],
    });
    const resolve = (expression: string) =>
      resolveRuleDetailValues({ id: group.id, expression }, group);

    expect(resolve("latest_value <= 10")).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Max basis",
      [RULE_DETAIL_KEYS.documentReference]: "max-ref",
    });
    expect(resolve("latest_value >= 2")).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Min basis",
      [RULE_DETAIL_KEYS.documentReference]: "min-ref",
      [RULE_DETAIL_KEYS.units]: "bar",
    });
    expect(resolve("latest_value >= 3 && latest_value <= 8.5")).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Range basis",
      [RULE_DETAIL_KEYS.component]: "Valve",
    });
  });

  it("does not borrow another row's details when the paired breach rule has none", () => {
    const group = makeRuleGroup({
      rules: [
        makeRule({ id: "a-breach", expression: "latest_value > 10" }),
        makeRule({ id: "a-within", expression: "latest_value <= 10" }),
        makeRule({
          id: "b-breach",
          expression: "latest_value < 2",
          metadata: { basis: "Other row", units: "bar" },
        }),
        makeRule({ id: "b-within", expression: "latest_value >= 2" }),
      ],
    });
    expect(
      resolveRuleDetailValues({ id: group.id, expression: "latest_value <= 10" }, group)
    ).toEqual({});
  });

  it("gives no fallback to rules without pairing information", () => {
    const group = makeRuleGroup({
      rules: [
        makeRule({ id: "red", expression: "x > 20", metadata: { basis: "Red basis" } }),
        makeRule({ id: "plain", expression: "x > 5 && x < 10" }),
        makeRule({ id: "other", expression: "y >= 1", metadata: { units: "bar" } }),
      ],
    });
    expect(resolveRuleDetailValues({ id: group.id, expression: "x > 5 && x < 10" }, group)).toEqual(
      {}
    );
    expect(resolveRuleDetailValues({ id: group.id, expression: "unmatched" }, group)).toEqual({});
  });

  it("keeps the group-wide fallback for a single-rule group", () => {
    const group = makeRuleGroup({
      rules: [makeRule({ id: "only", expression: "x > 20", metadata: { basis: "Only basis" } })],
    });
    expect(resolveRuleDetailValues({ id: group.id, expression: "other" }, group)).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Only basis",
    });
  });

  it("prefers the fired rule over earlier rules of the group", () => {
    const group = makeRuleGroup({
      rules: [
        makeRule({ id: "red", expression: "x > 20", metadata: { basis: "Red basis" } }),
        makeRule({ id: "orange", expression: "x > 10", metadata: { basis: "Orange basis" } }),
      ],
    });

    expect(resolveRuleDetailValues({ id: group.id, expression: "x > 10" }, group)).toEqual({
      [RULE_DETAIL_KEYS.basis]: "Orange basis",
    });
  });

  it("fills only the details the fired rule lacks", () => {
    const values = resolveRuleDetailValues(
      { id: "rg-import", expression: "latest_value <= 10", metadata: { basis: "Own basis" } },
      importedGroup
    );
    expect(values[RULE_DETAIL_KEYS.basis]).toBe("Own basis");
    expect(values[RULE_DETAIL_KEYS.documentReference]).toBe("https://docs.example/limits");
  });

  it("ignores blank and non-text metadata values", () => {
    const group = makeRuleGroup({
      rules: [
        makeRule({
          id: "r1",
          expression: "x > 1",
          // DMS metadata is JSON, so a value can arrive as a number.
          metadata: JSON.parse('{ "basis": "   ", "units": 5 }'),
        }),
      ],
    });
    expect(resolveRuleDetailValues({ id: group.id, expression: "x > 1" }, group)).toEqual({});
  });

  it("uses only the output metadata when the group is unknown", () => {
    expect(
      resolveRuleDetailValues(
        { id: "missing", expression: "x > 1", metadata: { units: " psi " } },
        undefined
      )
    ).toEqual({ [RULE_DETAIL_KEYS.units]: "psi" });
  });
});

describe("selectAssignedRuleDetails", () => {
  it("lists groups in the Rules tab order, not the order they were assigned in", () => {
    const groupA = makeRuleGroup({ id: "rg-a", rules: [makeRule({ id: "a1" })] });
    const groupB = makeRuleGroup({ id: "rg-b", rules: [makeRule({ id: "b1" })] });
    const entries = selectAssignedRuleDetails(
      { ruleGroups: [groupA, groupB], shapeRuleGroups: { s1: ["rg-b", "rg-a"] } },
      "s1",
      "Asset"
    );
    expect(entries.map((e) => e.group.id)).toEqual(["rg-a", "rg-b"]);
  });
});
