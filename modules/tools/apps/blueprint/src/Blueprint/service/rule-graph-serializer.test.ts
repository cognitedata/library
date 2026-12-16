import type { Rule, RuleOutput } from "@/Blueprint/typings";
import { makeRule, makeRuleGroup } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";
import {
  ruleBundleNodeProperties,
  ruleGroupLibrarySignature,
  ruleGroupNodeProperties,
  serializeRuleSubtree,
} from "./rule-graph-serializer";

type Item = { externalId: string; sources?: Array<{ properties: Record<string, unknown> }> };
const props = (item: Item | undefined) => item?.sources?.[0]?.properties ?? {};

const binding = (property: string, subExtractor?: string) => ({
  space: "cdf_cdm",
  view: "CogniteAsset",
  version: "v1",
  property,
  extractor: "value" as const,
  ...(subExtractor ? { subExtractor } : {}),
});

describe("rule group and bundle nodes", () => {
  it("always writes tags, so clearing them reaches DMS", () => {
    expect(
      ruleGroupNodeProperties({ name: "G", tags: ["a"] }, { createdBy: "u", isGlobal: false })
    ).toMatchObject({ tags: ["a"] });
    expect(
      ruleGroupNodeProperties({ name: "G", tags: [] }, { createdBy: "u", isGlobal: false }).tags
    ).toEqual([]);
    expect(
      ruleGroupNodeProperties({ name: "G" }, { createdBy: "u", isGlobal: false }).tags
    ).toEqual([]);
  });

  it("writes bundle tags", () => {
    expect(
      ruleBundleNodeProperties({ name: "B", tags: ["unit-1"] }, { isGlobal: false }).tags
    ).toEqual(["unit-1"]);
    expect(ruleBundleNodeProperties({ name: "B" }, { isGlobal: true }).tags).toEqual([]);
  });
});

describe("serializeRuleSubtree", () => {
  it("writes one binding per position with its sortOrder and subExtractor", async () => {
    const rule = makeRule({
      id: "r1",
      propertyBinding: [binding("pressure", "max"), binding("pressure")],
    });
    const items = (await serializeRuleSubtree(rule, 3, { groupId: "g1" })) as Item[];
    const ids = items.map((i) => i.externalId);
    // Two bindings of the same property are two bindings, not one.
    expect(ids).toEqual(["r1_output", "r1_bind_0", "r1_bind_1", "r1"]);
    expect(props(items[1])).toMatchObject({ sortOrder: 0, subExtractor: "max" });
    expect(props(items[2])).toMatchObject({ sortOrder: 1 });
    expect(props(items[2])).not.toHaveProperty("subExtractor");
    // The position is the priority.
    expect(props(items[3])).toMatchObject({ priority: 3, ruleGroup: { externalId: "g1" } });
  });

  it("keeps gradient fields of the rule and its output", async () => {
    const rule: Rule<RuleOutput> = makeRule({
      id: "r2",
      type: "gradient",
      gradient: "linear",
      output: { colorScale: ["#000", "#fff"], gradientMin: 0, gradientMax: 10 } as RuleOutput,
    });
    const items = (await serializeRuleSubtree(rule, 0, { groupId: "g1" })) as Item[];
    expect(props(items[0])).toMatchObject({
      colorScale: ["#000", "#fff"],
      gradientMin: 0,
      gradientMax: 10,
    });
    expect(props(items.at(-1))).toMatchObject({ ruleType: "gradient", gradient: "linear" });
  });

  it("leaves out what the rule does not have, so the reconcile can clear it", async () => {
    const items = (await serializeRuleSubtree(makeRule({ id: "r3" }), 0, {
      groupId: "g1",
    })) as Item[];
    const rule = props(items.at(-1));
    expect(rule).not.toHaveProperty("gradient");
    expect(rule).not.toHaveProperty("metadata");
  });
});

describe("ruleGroupLibrarySignature", () => {
  it("changes when only a rule's metadata changes", () => {
    const base = makeRuleGroup({ id: "g", rules: [makeRule({ id: "r" })] });
    const withMeta = makeRuleGroup({
      id: "g",
      rules: [makeRule({ id: "r", metadata: { source: "import" } })],
    });
    expect(ruleGroupLibrarySignature(withMeta)).not.toBe(ruleGroupLibrarySignature(base));
  });

  it("changes when only tags or a binding's subExtractor change", () => {
    const base = makeRuleGroup({
      id: "g",
      rules: [makeRule({ id: "r", propertyBinding: [binding("p")] })],
    });
    expect(ruleGroupLibrarySignature({ ...base, tags: ["x"] })).not.toBe(
      ruleGroupLibrarySignature(base)
    );
    const sub = makeRuleGroup({
      id: "g",
      rules: [makeRule({ id: "r", propertyBinding: [binding("p", "min")] })],
    });
    expect(ruleGroupLibrarySignature(sub)).not.toBe(ruleGroupLibrarySignature(base));
  });
});
