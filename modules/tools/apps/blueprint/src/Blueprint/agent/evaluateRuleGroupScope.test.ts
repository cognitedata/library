import { describe, expect, it, vi } from "vitest";

// Ornate drags in Konva canvas dependencies; a light stub keeps this unit test in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => nodes ?? [],
}));

import {
  type RuleGroupShapeMatch,
  filterRuleGroupMatchesByAssetScope,
  resolveAssetExternalIdsFromNames,
  sortAndCapRuleGroupMatches,
} from "./ruleGroupEvaluation";

const matches: RuleGroupShapeMatch[] = [
  { name: "E-303A", externalId: "ext-a", matchedRule: "A", resolvedValues: { likelihood: "A" } },
  { name: "E-303B", externalId: "ext-b", matchedRule: "A", resolvedValues: { likelihood: "A" } },
  { name: "E-900", externalId: "ext-other", matchedRule: "B", resolvedValues: { likelihood: "B" } },
];

describe("filterRuleGroupMatchesByAssetScope", () => {
  it("returns all matches when assetExternalIds is omitted", () => {
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, undefined);
    expect(filteredMatches).toHaveLength(3);
    expect(scoped).toBe(false);
  });

  it("filters to listed externalIds", () => {
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, [
      "ext-a",
      "ext-b",
    ]);
    expect(filteredMatches.map((m) => m.externalId)).toEqual(["ext-a", "ext-b"]);
    expect(scoped).toBe(true);
  });

  it("returns no matches for an empty scope array", () => {
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, []);
    expect(filteredMatches).toHaveLength(0);
    expect(scoped).toBe(true);
  });

  it("filters by assetNames via exact canvas name match", () => {
    const ornate = [
      { attrs: { coreAssetName: "PS8-PI0003E", coreAssetExternalId: "ext-03e" } },
      { attrs: { coreAssetName: "E-303E", coreAssetExternalId: "ext-e303e" } },
    ];
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(
      [
        ...matches,
        {
          name: "PS8-PI0003E",
          externalId: "ext-03e",
          matchedRule: "CR",
          resolvedValues: {},
        },
        {
          name: "E-303E",
          externalId: "ext-e303e",
          matchedRule: "CR",
          resolvedValues: {},
        },
      ],
      undefined,
      { assetNames: ["PS8-PI0003E"], liveOrnate: ornate as never }
    );
    expect(scoped).toBe(true);
    expect(filteredMatches.map((m) => m.externalId)).toEqual(["ext-03e"]);
  });

  it("resolveAssetExternalIdsFromNames does not substring-match 03E to E-303E", () => {
    const ornate = [{ attrs: { coreAssetName: "E-303E", coreAssetExternalId: "ext-e303e" } }];
    const ids = resolveAssetExternalIdsFromNames(ornate as never, ["03E"]);
    expect([...ids]).toEqual([]);
  });

  it("parseAssetNameQueries prefers parenthetical canonical", () => {
    const ornate = [
      { attrs: { coreAssetName: "PS8-PI0003E", coreAssetExternalId: "ext-canonical" } },
    ];
    const ids = resolveAssetExternalIdsFromNames(ornate as never, ["upstream 03E (PS8-PI0003E)"]);
    expect([...ids]).toEqual(["ext-canonical"]);
  });
});

const rankedMatches: RuleGroupShapeMatch[] = [
  {
    name: "E-312A",
    externalId: "ext-812a",
    matchedRule: "CR",
    resolvedValues: { corrosionRateMpy: 3 },
  },
  {
    name: "PS8-PI0001B",
    externalId: "ext-ps8",
    matchedRule: "CR",
    resolvedValues: { corrosionRateMpy: 13 },
  },
  {
    name: "C-301B",
    externalId: "ext-c801",
    matchedRule: "CR",
    resolvedValues: { corrosionRateMpy: 10 },
  },
  {
    name: "E-313A",
    externalId: "ext-813a",
    matchedRule: "CR",
    resolvedValues: { corrosionRateMpy: 5 },
  },
];

describe("sortAndCapRuleGroupMatches", () => {
  it("returns matches unchanged when sort and topN omitted", () => {
    const {
      matches: out,
      sorted,
      capped,
    } = sortAndCapRuleGroupMatches(rankedMatches, undefined, undefined);
    expect(out).toEqual(rankedMatches);
    expect(sorted).toBe(false);
    expect(capped).toBe(false);
  });

  it("sorts by resolvedValues field descending", () => {
    const { matches: out, sorted } = sortAndCapRuleGroupMatches(
      rankedMatches,
      "corrosionRateMpy",
      undefined
    );
    expect(sorted).toBe(true);
    expect(out.map((m) => m.name)).toEqual(["PS8-PI0001B", "C-301B", "E-313A", "E-312A"]);
  });

  it("applies topN after sort", () => {
    const {
      matches: out,
      sorted,
      capped,
    } = sortAndCapRuleGroupMatches(rankedMatches, "corrosionRateMpy", 2);
    expect(sorted).toBe(true);
    expect(capped).toBe(true);
    expect(out).toHaveLength(2);
    expect(out.map((m) => m.externalId)).toEqual(["ext-ps8", "ext-c801"]);
  });

  it("coerces string numeric resolvedValues for sort", () => {
    const stringVals: RuleGroupShapeMatch[] = [
      {
        name: "A",
        externalId: "a",
        matchedRule: "CR",
        resolvedValues: { corrosionRateMpy: "9" },
      },
      {
        name: "B",
        externalId: "b",
        matchedRule: "CR",
        resolvedValues: { corrosionRateMpy: "12" },
      },
    ];
    const { matches: out } = sortAndCapRuleGroupMatches(stringVals, "corrosionRateMpy", 1);
    expect(out[0].externalId).toBe("b");
  });
});
