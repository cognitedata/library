import { normalizeRuleBundle } from "./normalize-rule-bundle";

describe("normalizeRuleBundle", () => {
  it("materializes optional flags to runtime defaults", () => {
    const normalized = normalizeRuleBundle({
      id: "b1",
      name: "Bundle",
      ruleGroupIds: ["g1"],
    });

    expect(normalized).toMatchObject({
      description: "",
      bulkApply: true,
      enabled: true,
      displayOrder: 0,
      isGlobal: false,
    });
  });

  it("respects explicit false/off values", () => {
    const normalized = normalizeRuleBundle({
      id: "b2",
      name: "Off bundle",
      ruleGroupIds: [],
      bulkApply: false,
      enabled: false,
      isGlobal: true,
      displayOrder: 3,
      description: "desc",
    });

    expect(normalized.bulkApply).toBe(false);
    expect(normalized.enabled).toBe(false);
    expect(normalized.isGlobal).toBe(true);
    expect(normalized.displayOrder).toBe(3);
    expect(normalized.description).toBe("desc");
  });
});
