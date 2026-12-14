import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";
import { handleUpdateRule } from "./blueprintToolHandlers";

describe("update_rule on a Rule Library group", () => {
  it("is refused: library rules change only in the Rule Library", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "lib", name: "Library limits", isGlobal: true, rules: [makeRule()] }),
      ],
    });
    const result = handleUpdateRule(
      { ruleGroupName: "Library limits", ruleIndex: 0, expression: "x > 1" },
      blueprint
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("Rule Library");
  });

  it("still previews a change to the blueprint's own group", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [makeRuleGroup({ id: "own", name: "Own limits", rules: [makeRule()] })],
    });
    const result = handleUpdateRule(
      { ruleGroupName: "Own limits", ruleIndex: 0, expression: "x > 1" },
      blueprint
    );
    expect(result.ok).toBe(true);
  });
});
