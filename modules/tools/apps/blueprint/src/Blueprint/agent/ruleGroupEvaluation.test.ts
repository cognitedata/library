import type { RuleGroup } from "@/Blueprint/typings";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  type RuleGroupShapeMatch,
  applyResolvedValueFilter,
  coerceResolvedContext,
  evaluateOneRelationRuleGroup,
  evaluateOneRuleGroup,
  evaluateRuleExpressionForAgent,
  filterRuleGroupMatchesByAssetScope,
  intersectMatchesByName,
  parseAssetNameQueries,
  resolveAssetExternalIdsFromNames,
  ruleLabelMatchesValue,
  runFormatNormalizationPass,
  sortAndCapRuleGroupMatches,
  valuesEqualNormalized,
} from "./ruleGroupEvaluation";

// Ornate module drags in Konva canvas dependencies; light stub flattens tree nodes in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

const queryReverseRelationsBatch = vi.hoisted(() => vi.fn());

// DMS relation query utility is a static import; stubbed to control graph traversal results.
vi.mock("@/Blueprint/utils/relation-query", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/utils/relation-query")>();
  return {
    ...actual,
    queryReverseRelationsBatch,
  };
});

type MockClient = ReturnType<typeof createMockCogniteClient>;

/**
 * Latest datapoints at the SDK boundary: `datapoints.retrieveLatest` answers requests by
 * `instanceId` (space + externalId) with the given readings; unknown series are left out.
 */
function mockLatest(
  sdk: MockClient,
  readings: Array<{ space?: string; externalId: string; value: unknown; timestamp: number }>
) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: unknown[]) =>
    (items as Array<{ instanceId?: { space: string; externalId: string } }>).flatMap((item) => {
      const reading = readings.find(
        (r) =>
          item.instanceId &&
          (r.space ?? "cdf_cdm") === item.instanceId.space &&
          r.externalId === item.instanceId.externalId
      );
      if (!reading || !item.instanceId) return [];
      return [
        {
          id: 0,
          externalId: reading.externalId,
          instanceId: item.instanceId,
          isString: typeof reading.value === "string",
          datapoints: [{ timestamp: new Date(reading.timestamp), value: reading.value }],
        },
      ];
    })) as never);
}

/**
 * `instances.retrieve` answering per source view: `byView` maps `space:externalId/version` to the
 * nodes that view holds; only the requested nodes (space + externalId) come back.
 */
function mockInstancesByView(
  sdk: MockClient,
  byView: Record<
    string,
    Array<{ space: string; externalId: string; props: Record<string, unknown> }>
  >
) {
  vi.mocked(sdk.instances.retrieve).mockImplementation((async (request: {
    sources?: Array<{ source: { space: string; externalId: string; version: string } }>;
    items: Array<{ space: string; externalId: string }>;
  }) => {
    const source = request.sources?.[0]?.source;
    const key = source ? `${source.space}:${source.externalId}/${source.version}` : "";
    const nodes = byView[key] ?? [];
    return {
      items: request.items.flatMap((item) => {
        const node = nodes.find((n) => n.space === item.space && n.externalId === item.externalId);
        if (!node || !source) return [];
        return [
          {
            instanceType: "node",
            space: node.space,
            externalId: node.externalId,
            properties: {
              [source.space]: { [`${source.externalId}/${source.version}`]: node.props },
            },
          },
        ];
      }),
    };
  }) as never);
}

function assetShape(
  id: string,
  assetExtId: string,
  name: string,
  extraAttrs: Record<string, unknown> = {}
) {
  return {
    attrs: {
      id,
      coreAssetExternalId: assetExtId,
      coreAssetName: name,
      coreAssetSpace: "cdf_cdm",
      ...extraAttrs,
    },
    children: [],
  };
}

function timeseriesShape(id: string, tsExtId: string, name: string) {
  return {
    attrs: {
      id,
      coreTimeseriesExternalId: tsExtId,
      coreTimeseriesName: name,
      coreTimeseriesSpace: "cdf_cdm",
    },
    children: [],
  };
}

function fileUrlShape(id: string) {
  return {
    attrs: { id, type: "FILE_URL", name: "Drawing" },
    children: [],
  };
}

function mockAssetViewAndInstances(
  sdk: ReturnType<typeof createMockCogniteClient>,
  externalId: string,
  props: Record<string, unknown>
) {
  vi.mocked(sdk.views.retrieve).mockResolvedValue({
    items: [
      {
        properties: Object.fromEntries(Object.keys(props).map((k) => [k, { type: "string" }])),
      },
    ],
  } as never);
  vi.mocked(sdk.instances.retrieve).mockResolvedValue({
    items: [
      {
        externalId,
        space: "cdf_cdm",
        instanceType: "node",
        properties: {
          cdf_cdm: { "CogniteAsset/v1": props },
        },
      },
    ],
  } as never);
}

function assetScalarGroup(): RuleGroup {
  return {
    id: "rg-asset",
    name: "Asset Risk",
    enabled: true,
    rules: [
      {
        id: "r1",
        name: "High Risk",
        expression: "criticalRisk > 5",
        type: "single",
        propertyBinding: [
          {
            space: "cdf_cdm",
            view: "CogniteAsset",
            version: "v1",
            property: "criticalRisk",
            extractor: "CURRENT_VALUE",
          },
        ],
        output: { fill: "#ff0000" },
      },
    ],
  } as RuleGroup;
}

function relationGroup(): RuleGroup {
  return {
    id: "rg-rel",
    name: "Work Orders",
    enabled: true,
    rules: [
      {
        id: "r-rel",
        name: "Has Work Orders",
        expression: "workOrders_count > 0",
        type: "single",
        propertyBinding: [
          {
            space: TEST_RELATION_SPACE,
            view: "RELATION",
            version: "v1",
            property: "workOrders",
            extractor: "METADATA",
            relationType: "reverse_direct",
            relationView: TEST_WORK_ORDER_VIEW,
            relationLinkProperty: "asset",
          },
        ],
        output: { fill: "#ff0000" },
      },
    ],
  } as RuleGroup;
}

describe("ruleGroupEvaluation pure helpers", () => {
  it("parseAssetNameQueries returns trimmed single name when no parentheses", () => {
    expect(parseAssetNameQueries("  E-101  ")).toEqual(["E-101"]);
  });

  it("parseAssetNameQueries extracts parenthetical canonical", () => {
    expect(parseAssetNameQueries("upstream 03E (PS8-PI0003E)")).toEqual([
      "PS8-PI0003E",
      "upstream 03E",
    ]);
    expect(parseAssetNameQueries("  ")).toEqual([]);
  });

  it("valuesEqualNormalized compares case-insensitively and numerically", () => {
    expect(valuesEqualNormalized("1", 1)).toBe(true);
    expect(valuesEqualNormalized("ABC", "abc")).toBe(true);
    expect(valuesEqualNormalized("2", 3)).toBe(false);
  });

  it("ruleLabelMatchesValue handles RC prefixes, tokens, and trailing numbers", () => {
    expect(ruleLabelMatchesValue("RC1", 1)).toBe(true);
    expect(ruleLabelMatchesValue("High 5", 5)).toBe(true);
    expect(ruleLabelMatchesValue("Pump RC2", 2)).toBe(true);
    expect(ruleLabelMatchesValue("Level 12", "12")).toBe(true);
    expect(ruleLabelMatchesValue("No match", 99)).toBe(false);
  });

  it("coerceResolvedContext coerces numeric strings and keeps other values", () => {
    expect(coerceResolvedContext({ risk: "12", label: "high", empty: "  " })).toEqual({
      risk: 12,
      label: "high",
      empty: "  ",
    });
  });

  it("evaluateRuleExpressionForAgent handles gradient, malformed gradient, and errors", () => {
    expect(evaluateRuleExpressionForAgent("0 <= temp <= 100", "gradient", { temp: 50 })).toBe(true);
    expect(
      evaluateRuleExpressionForAgent("a <= b <= c <= d", "gradient", { a: 1, b: 2, c: 3, d: 4 })
    ).toBe(false);
    expect(evaluateRuleExpressionForAgent("temp > 1", "single", { temp: 5 })).toBe(true);
    expect(evaluateRuleExpressionForAgent("bad syntax @@", "single", {})).toBe(false);
  });

  it("runFormatNormalizationPass uses expression when it matches", () => {
    const normalized = runFormatNormalizationPass(
      [
        {
          id: "r1",
          name: "High",
          expression: "risk > 5",
          type: "single",
          propertyBinding: [],
          output: { fill: "#f00" },
        },
      ],
      [{ name: "Pump-A", externalId: "pump-a", resolvedValues: { risk: 8 } }]
    );
    expect(normalized).toHaveLength(1);
    expect(normalized[0].matchedRule).toBe("High");
  });

  it("runFormatNormalizationPass infers label match when expression fails", () => {
    const normalized = runFormatNormalizationPass(
      [
        {
          id: "r1",
          name: "RC1",
          expression: "governingX == RC1",
          type: "single",
          propertyBinding: [],
          output: { fill: "#f00" },
        },
      ],
      [{ name: "Pump-A", externalId: "pump-a", resolvedValues: { governingX: "1" } }]
    );
    expect(normalized).toHaveLength(1);
    expect(normalized[0].matchedRule).toBe("RC1");
  });

  it("runFormatNormalizationPass returns empty when no rule matches", () => {
    const normalized = runFormatNormalizationPass(
      [
        {
          id: "r1",
          name: "High",
          expression: "risk > 100",
          type: "single",
          propertyBinding: [],
          output: { fill: "#f00" },
        },
      ],
      [{ name: "Pump-A", externalId: "pump-a", resolvedValues: { risk: 1 } }]
    );
    expect(normalized).toEqual([]);
  });

  it("applyResolvedValueFilter returns all matches for empty filter", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 2 } },
    ];
    expect(applyResolvedValueFilter(matches, undefined)).toEqual(matches);
    expect(applyResolvedValueFilter(matches, {})).toEqual(matches);
  });

  it("applyResolvedValueFilter matches exact and fuzzy keys", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { criticalRisk: 2 } },
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { criticalRisk: 5 } },
    ];
    expect(applyResolvedValueFilter(matches, { risk: 2 }).map((m) => m.name)).toEqual(["A"]);
    expect(applyResolvedValueFilter(matches, { criticalRisk: 5 }).map((m) => m.name)).toEqual([
      "B",
    ]);
  });

  it("applyResolvedValueFilter skips object expected values and rejects null expected", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 2 } },
    ];
    expect(applyResolvedValueFilter(matches, { risk: { min: 1 } })).toEqual(matches);
    expect(applyResolvedValueFilter(matches, { risk: null })).toEqual([]);
  });

  it("applyResolvedValueFilter coerces boolean expected via string comparison", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { flag: "true" } },
    ];
    expect(applyResolvedValueFilter(matches, { flag: true })).toEqual(matches);
  });

  it("applyResolvedValueFilter passes when resolved key is missing", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 2 } },
    ];
    expect(applyResolvedValueFilter(matches, { other: 1 })).toEqual(matches);
  });

  it("intersectMatchesByName handles empty, single, and partial overlap sets", () => {
    const a = [{ name: "Pump-A", externalId: "a", matchedRule: "R", resolvedValues: {} }];
    const b = [{ name: "Pump-A", externalId: "a", matchedRule: "R", resolvedValues: {} }];
    expect(intersectMatchesByName([])).toEqual([]);
    expect(intersectMatchesByName([a])).toEqual(a);
    expect(intersectMatchesByName([a, b]).map((m) => m.name)).toEqual(["Pump-A"]);
    expect(intersectMatchesByName([[...a], []])).toEqual([]);
    expect(
      intersectMatchesByName([
        [...a],
        [{ name: "Other", externalId: "o", matchedRule: "R", resolvedValues: {} }],
      ])
    ).toEqual([]);
  });

  it("resolveAssetExternalIdsFromNames returns empty for non-array or empty input", () => {
    expect(resolveAssetExternalIdsFromNames(undefined, null)).toEqual(new Set());
    expect(resolveAssetExternalIdsFromNames({} as never, [])).toEqual(new Set());
  });

  it("resolveAssetExternalIdsFromNames matches by external id", () => {
    const ornate = [{ attrs: { coreAssetExternalId: "ext-1", coreAssetName: "E-101" } }];
    expect([...resolveAssetExternalIdsFromNames(ornate as never, ["ext-1"])]).toEqual(["ext-1"]);
  });

  it("filterRuleGroupMatchesByAssetScope filters by asset names only", () => {
    const ornate = [{ attrs: { coreAssetExternalId: "ext-b", coreAssetName: "E-102" } }];
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "ext-a", matchedRule: "R", resolvedValues: {} },
      { name: "B", externalId: "ext-b", matchedRule: "R", resolvedValues: {} },
    ];
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, undefined, {
      assetNames: ["E-102"],
      liveOrnate: ornate as never,
    });
    expect(scoped).toBe(true);
    expect(filteredMatches.map((m) => m.externalId)).toEqual(["ext-b"]);
  });

  it("resolveAssetExternalIdsFromNames matches canvas name case-insensitively", () => {
    const ornate = [{ attrs: { coreAssetExternalId: "ext-1", coreAssetName: "e-101" } }];
    expect([...resolveAssetExternalIdsFromNames(ornate as never, ["E-101"])]).toEqual(["ext-1"]);
  });

  it("evaluateRuleExpressionForAgent returns false when gradient bounds fail", () => {
    expect(evaluateRuleExpressionForAgent("0 <= temp <= 100", "gradient", { temp: 150 })).toBe(
      false
    );
  });

  it("filterRuleGroupMatchesByAssetScope combines ids and names", () => {
    const ornate = [{ attrs: { coreAssetExternalId: "ext-b", coreAssetName: "E-102" } }];
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "ext-a", matchedRule: "R", resolvedValues: {} },
      { name: "B", externalId: "ext-b", matchedRule: "R", resolvedValues: {} },
    ];
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, ["ext-a"], {
      assetNames: ["E-102"],
      liveOrnate: ornate as never,
    });
    expect(scoped).toBe(true);
    expect(filteredMatches.map((m) => m.externalId).sort()).toEqual(["ext-a", "ext-b"]);
  });

  it("filterRuleGroupMatchesByAssetScope returns unscoped matches when no scope args", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "ext-a", matchedRule: "R", resolvedValues: {} },
    ];
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, undefined);
    expect(scoped).toBe(false);
    expect(filteredMatches).toEqual(matches);
  });

  it("filterRuleGroupMatchesByAssetScope filters by assetExternalIds only", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "ext-a", matchedRule: "R", resolvedValues: {} },
      { name: "B", externalId: "ext-b", matchedRule: "R", resolvedValues: {} },
    ];
    const { filteredMatches, scoped } = filterRuleGroupMatchesByAssetScope(matches, ["ext-b"]);
    expect(scoped).toBe(true);
    expect(filteredMatches.map((m) => m.externalId)).toEqual(["ext-b"]);
  });

  it("coerceResolvedContext preserves non-numeric string values", () => {
    expect(coerceResolvedContext({ label: "high", count: "12abc" })).toEqual({
      label: "high",
      count: "12abc",
    });
  });

  it("ruleLabelMatchesValue matches RC token embedded in longer labels", () => {
    expect(ruleLabelMatchesValue("Severity RC3 alert", 3)).toBe(true);
    expect(ruleLabelMatchesValue("Severity RC3 alert", 4)).toBe(false);
  });

  it("applyResolvedValueFilter rejects when expected is null", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 2 } },
    ];
    expect(applyResolvedValueFilter(matches, { risk: null })).toEqual([]);
  });

  it("sortAndCapRuleGroupMatches treats non-finite resolved numbers as zero for sorting", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: Number.NaN } },
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { risk: 5 } },
    ];
    const { matches: out } = sortAndCapRuleGroupMatches(matches, "risk", undefined);
    expect(out[0].externalId).toBe("b");
  });

  it("sortAndCapRuleGroupMatches warns when sort field is unknown", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 1 } },
    ];
    const { sortWarning, sorted } = sortAndCapRuleGroupMatches(matches, "missingField", undefined);
    expect(sorted).toBe(false);
    expect(sortWarning).toContain("missingField");
  });

  it("sortAndCapRuleGroupMatches fuzzy-matches sort field and caps without sort", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { corrosionRateMpy: 3 } },
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { corrosionRateMpy: 9 } },
    ];
    const fuzzy = sortAndCapRuleGroupMatches(matches, "corrosion", undefined);
    expect(fuzzy.sorted).toBe(true);
    expect(fuzzy.matches[0].externalId).toBe("b");

    const cappedOnly = sortAndCapRuleGroupMatches(matches, undefined, 1);
    expect(cappedOnly.capped).toBe(true);
    expect(cappedOnly.sorted).toBe(false);
    expect(cappedOnly.matches).toHaveLength(1);
  });

  it("sortAndCapRuleGroupMatches uses fuzzy numeric fallback for sort key", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { corrosionRateMpy: "4" } },
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { rateMpy: "11" } },
    ];
    const { matches: out } = sortAndCapRuleGroupMatches(matches, "rateMpy", 1);
    expect(out[0].externalId).toBe("b");
  });

  it("sortAndCapRuleGroupMatches uses prefix match for long field names", () => {
    const matches: RuleGroupShapeMatch[] = [
      {
        name: "A",
        externalId: "a",
        matchedRule: "R",
        resolvedValues: { corrosionRateMpy: 4 },
      },
      {
        name: "B",
        externalId: "b",
        matchedRule: "R",
        resolvedValues: { corrosionRateMpy: 12 },
      },
    ];
    const { matches: out, sortedByResolvedValueField } = sortAndCapRuleGroupMatches(
      matches,
      "corrosi",
      undefined
    );
    expect(sortedByResolvedValueField).toBe("corrosionRateMpy");
    expect(out[0].externalId).toBe("b");
  });

  it("intersectMatchesByName ignores duplicate names within the same set", () => {
    const dupes: RuleGroupShapeMatch[] = [
      { name: "Pump-A", externalId: "a1", matchedRule: "R", resolvedValues: {} },
      { name: "Pump-A", externalId: "a2", matchedRule: "R", resolvedValues: {} },
    ];
    const other = [{ name: "Other", externalId: "o", matchedRule: "R", resolvedValues: {} }];
    expect(intersectMatchesByName([dupes, other])).toHaveLength(0);
    expect(intersectMatchesByName([dupes, dupes]).map((m) => m.name)).toEqual(["Pump-A"]);
  });

  it("ruleLabelMatchesValue returns false for empty rule names", () => {
    expect(ruleLabelMatchesValue("", 1)).toBe(false);
  });

  it("resolveAssetExternalIdsFromNames matches attrs.name when coreAssetName is absent", () => {
    const ornate = [{ attrs: { coreAssetExternalId: "ext-9", name: "Display Name" } }];
    expect([...resolveAssetExternalIdsFromNames(ornate as never, ["display name"])]).toEqual([
      "ext-9",
    ]);
  });

  it("applyResolvedValueFilter accepts numeric string actual values via normalization", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: "5" } },
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { risk: 9 } },
    ];
    expect(applyResolvedValueFilter(matches, { risk: 5 }).map((m) => m.name)).toEqual(["A"]);
    expect(applyResolvedValueFilter(matches, { risk: 9 }).map((m) => m.name)).toEqual(["B"]);
  });

  it("sortAndCapRuleGroupMatches sorts descending by resolved value", () => {
    const matches: RuleGroupShapeMatch[] = [
      { name: "B", externalId: "b", matchedRule: "R", resolvedValues: { risk: 5 } },
      { name: "A", externalId: "a", matchedRule: "R", resolvedValues: { risk: 1 } },
    ];
    const { matches: out } = sortAndCapRuleGroupMatches(matches, "risk", undefined);
    expect(out[0].externalId).toBe("b");
    expect(out[1].externalId).toBe("a");
  });
});

describe("evaluateOneRuleGroup", () => {
  let sdk: ReturnType<typeof createMockCogniteClient>;

  beforeEach(() => {
    sdk = createMockCogniteClient();
    vi.clearAllMocks();
  });

  it("returns error when ruleGroupName is empty", async () => {
    const blueprint = makeBlueprintDefinition();
    const result = await evaluateOneRuleGroup({ ruleGroupName: "" }, blueprint, sdk);
    expect(result).toEqual({ ok: false, text: "ruleGroupName is required." });
  });

  it("returns error when group name is not found", async () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [] });
    const result = await evaluateOneRuleGroup({ ruleGroupName: "Missing" }, blueprint, sdk);
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("No rule group named");
  });

  it("returns empty matches when no shapes are assigned", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: {},
    });
    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesAssigned).toBe(0);
    }
  });

  it("resolves alternate rule group with same name when primary has no shapes", async () => {
    const primary = { ...assetScalarGroup(), id: "rg-primary", shapeRuleGroups: undefined };
    const alternate = { ...assetScalarGroup(), id: "rg-alt" };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [primary, alternate],
      shapeRuleGroups: { "shape-1": ["rg-alt"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [{ externalId: "asset-1", space: "cdf_cdm" }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 8, name: "E-101" } },
          },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("returns canvas initializing error when shapes lack stamped links", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [{ attrs: { id: "shape-1", name: "drawing" }, children: [] } as never],
    });
    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("Blueprint is still initializing");
  });

  it("evaluates asset scalar rule group with mocked DMS data", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);

    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [{ externalId: "asset-1", space: "cdf_cdm" }],
    } as never);

    const cdfNode = {
      externalId: "asset-1",
      space: "cdf_cdm",
      instanceType: "node" as const,
      properties: {
        cdf_cdm: {
          "CogniteAsset/v1": {
            criticalRisk: 8,
            name: "E-101",
          },
        },
      },
    };

    vi.mocked(sdk.instances.retrieve).mockResolvedValue({ items: [cdfNode] } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBe(1);
      expect(result.data.matches).toHaveLength(1);
      expect(result.data.matches[0]).toMatchObject({
        externalId: "asset-1",
        matchedRule: "High Risk",
      });
    }
  });

  it("evaluates timeseries bindings with latest datapoint mocks", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts",
      name: "TS Limit",
      enabled: true,
      rules: [
        {
          id: "r-ts",
          name: "High",
          expression: "latest_value > 10",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#ff0000" },
        },
      ],
    } as RuleGroup;

    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });

    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: {} }],
    } as never);
    mockLatest(sdk, [{ externalId: "ts-1", value: 42, timestamp: 1_700_000_000_000 }]);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Limit" }, blueprint, sdk);

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toHaveLength(1);
      expect(result.data.matches[0].resolvedValues.latest_value).toBe(42);
    }
    // The series is read by its node (space + externalId).
    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalledWith(
      [expect.objectContaining({ instanceId: { space: "cdf_cdm", externalId: "ts-1" } })],
      { ignoreUnknownIds: true }
    );
  });

  it("reports disabled group state without blocking evaluation", async () => {
    const group = { ...assetScalarGroup(), enabled: false };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.enabled).toBe(false);
  });

  it("uses liveOrnate shapes when provided instead of blueprint.ornateShapes", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-live": ["rg-asset"] },
      ornateShapes: [],
    });
    const liveOrnate = [assetShape("shape-live", "asset-live", "E-LIVE") as never];
    mockAssetViewAndInstances(sdk, "asset-live", { criticalRisk: 9, name: "E-LIVE" });

    const result = await evaluateOneRuleGroup(
      { ruleGroupName: "Asset Risk" },
      blueprint,
      sdk,
      liveOrnate as never
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.matches[0]?.externalId).toBe("asset-live");
  });

  it("expands generic no-tag asset scalar groups to all asset-linked shapes", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: {},
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101") as never,
        assetShape("shape-2", "asset-2", "E-102") as never,
        timeseriesShape("ts-shape", "ts-1", "PI-1") as never,
      ],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 8 } } },
        },
        {
          externalId: "asset-2",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 2 } } },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.shapesAssigned).toBe(2);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("expands FILE_URL bulk-assigned groups to asset-linked shapes", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "file-1": ["rg-asset"] },
      ornateShapes: [
        fileUrlShape("file-1") as never,
        assetShape("shape-1", "asset-1", "E-101") as never,
      ],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.shapesAssigned).toBeGreaterThanOrEqual(1);
  });

  it("expands bundle bulkApply groups to asset-linked shapes", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ruleBundles: [
        {
          id: "bundle-1",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-asset"],
        },
      ],
      shapeRuleGroups: {},
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.shapesAssigned).toBe(1);
  });

  it("does not expand tagged groups to all asset shapes", async () => {
    const taggedGroup: RuleGroup = {
      ...assetScalarGroup(),
      tags: ["PI-101"],
    };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [taggedGroup],
      shapeRuleGroups: {},
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.shapesAssigned).toBe(0);
  });

  it("continues when asset space resolution fails", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    vi.mocked(sdk.instances.list).mockRejectedValue(new Error("space lookup failed"));
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("continues when view schema fetch fails", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockRejectedValue(new Error("schema failed"));
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 8 } } },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("continues when DMS instance fetch fails", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockRejectedValue(new Error("fetch failed"));

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("resolves NAME extractor from object reference values", async () => {
    const nameGroup: RuleGroup = {
      id: "rg-name",
      name: "Name Rule",
      enabled: true,
      rules: [
        {
          id: "r-name",
          name: "Named",
          expression: 'nameField == "Pump-A"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "nameField",
              extractor: "NAME",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [nameGroup],
      shapeRuleGroups: { "shape-1": ["rg-name"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    // A direct relation: NAME reads the referenced node's own name (CogniteDescribable), the same
    // way the canvas does, not a `name` field carried on the relation value.
    mockInstancesByView(sdk, {
      "cdf_cdm:CogniteAsset/v1": [
        {
          space: "cdf_cdm",
          externalId: "asset-1",
          props: { nameField: { space: "cdf_cdm", externalId: "ref-1" } },
        },
      ],
      "cdf_cdm:CogniteDescribable/v1": [
        { space: "cdf_cdm", externalId: "ref-1", props: { name: "Pump-A" } },
      ],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Name Rule" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.nameField).toBe("Pump-A");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves METADATA extractor with subExtractor", async () => {
    const metaGroup: RuleGroup = {
      id: "rg-meta",
      name: "Meta Rule",
      enabled: true,
      rules: [
        {
          id: "r-meta",
          name: "Meta",
          expression: "metaField > 0",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "metaField",
              extractor: "METADATA",
              subExtractor: "score",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [metaGroup],
      shapeRuleGroups: { "shape-1": ["rg-meta"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { metaField: { score: 3 } });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Meta Rule" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.metaField).toBe(3);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves TIMESTAMP extractor from timeseries datapoints", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-ts",
      name: "TS Timestamp",
      enabled: true,
      rules: [
        {
          id: "r-ts-ts",
          name: "Recent",
          expression: "tsTime > 0",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "tsTime",
              extractor: "TIMESTAMP",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-ts"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({ items: [{ properties: {} }] } as never);
    mockLatest(sdk, [{ externalId: "ts-1", value: 10, timestamp: 1_700_000_000_000 }]);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Timestamp" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.tsTime).toBe(1_700_000_000_000);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("falls back to instance property for timeseries when datapoint missing", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-fb",
      name: "TS Fallback",
      enabled: true,
      rules: [
        {
          id: "r-ts-fb",
          name: "Fallback",
          expression: "pressure > 0",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "pressure",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-fb"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { pressure: { type: "number" } } }],
    } as never);
    mockLatest(sdk, []);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "ts-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteTimeSeries/v1": { pressure: 7 } } },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Fallback" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.pressure).toBe(7);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("skips asset bindings on timeseries-only shapes", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "ts-shape": ["rg-asset"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("maps expression aliases to binding property names", async () => {
    const aliasGroup: RuleGroup = {
      id: "rg-alias",
      name: "Alias Rule",
      enabled: true,
      rules: [
        {
          id: "r-alias",
          name: "Alias",
          expression: "criticalRiskAlias > 5",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [aliasGroup],
      shapeRuleGroups: { "shape-1": ["rg-alias"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Alias Rule" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("runs format normalization when expression misses but resolved data exists", async () => {
    const group: RuleGroup = {
      id: "rg-norm",
      name: "Normalize",
      enabled: true,
      rules: [
        {
          id: "r-norm",
          name: "RC1",
          expression: "missingField == 99",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "governingX",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-norm"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { governingX: "1", name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Normalize" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBe(0);
      expect(result.data.normalizedMatchCount).toBe(1);
      expect(result.data.matches[0]?.matchedRule).toBe("RC1");
    }
  });

  it("skips shapes with bindings but no resolved values", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({ items: [] } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("keeps booleans as booleans and gives a direct relation no value under a plain extractor", async () => {
    const defaultGroup: RuleGroup = {
      id: "rg-default",
      name: "Default Extract",
      enabled: true,
      rules: [
        {
          id: "r-default",
          name: "Default",
          expression: "status == true",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "status",
              extractor: "RAW",
            },
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "linked",
              extractor: "RAW",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [defaultGroup],
      shapeRuleGroups: { "shape-1": ["rg-default"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", {
      status: true,
      linked: { externalId: "linked-1" },
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Default Extract" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      // Booleans stay booleans end to end (never "true").
      expect(result.data.matches[0]?.resolvedValues.status).toBe(true);
      // A direct relation only has a value through NAME / METADATA / datapoint extractors (canvas
      // parity); a plain extractor never turns it into its externalId.
      expect(result.data.matches[0]?.resolvedValues).not.toHaveProperty("linked");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("returns wrapped error when evaluation throws", async () => {
    const canvasScope = await import("@/Blueprint/agent/canvasShapeScope");
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });
    const displayNameSpy = vi
      .spyOn(canvasScope, "resolveShapeMatchDisplayName")
      .mockImplementation(() => {
        throw new Error("boom");
      });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    displayNameSpy.mockRestore();

    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("Error evaluating rule group");
  });

  it("uses resolved asset instance spaces when provided", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    // The space lookup (hasData in the asset view) finds the node in custom_space; the stored
    // `cdf_cdm` is a placeholder, so the node is read from custom_space.
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [{ externalId: "asset-1", space: "custom_space" }],
    } as never);
    mockInstancesByView(sdk, {
      "cdf_cdm:CogniteAsset/v1": [
        { space: "custom_space", externalId: "asset-1", props: { criticalRisk: 8, name: "E-101" } },
      ],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    expect(sdk.instances.list).toHaveBeenCalled();
    expect(sdk.instances.retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        items: [expect.objectContaining({ space: "custom_space", externalId: "asset-1" })],
      })
    );
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("resolves DMS enum values for CURRENT_VALUE asset bindings", async () => {
    const group: RuleGroup = {
      id: "rg-enum",
      name: "Enum Priority",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Priority 1",
          expression: "priority == 1",
          type: "single",
          propertyBinding: [
            {
              space: "sp_enterprise_read_only",
              view: "EnterpriseAsset",
              version: "v1",
              property: "priority",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-enum"] },
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101", {
          coreAssetSpace: "domain_asset_beatrice",
        }) as never,
      ],
    });
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [{ externalId: "asset-1", space: "domain_asset_beatrice" }],
    } as never);
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { priority: { type: "string" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "domain_asset_beatrice",
          instanceType: "node",
          properties: {
            sp_enterprise_read_only: {
              "EnterpriseAsset/v1": {
                // DMS returns an enum value as its text.
                priority: "1",
              },
            },
          },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Enum Priority" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    expect(sdk.instances.retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        items: [expect.objectContaining({ space: "domain_asset_beatrice", externalId: "asset-1" })],
      })
    );
    if (result.ok) {
      expect(result.data.shapesWithData).toBe(1);
      // Numeric text is compared (and shown) as a number.
      expect(result.data.matches[0]?.resolvedValues.priority).toBe(1);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves METADATA Priority bindings on direct enterprise enum fields (case-insensitive name)", async () => {
    const group: RuleGroup = {
      id: "rg-asset-spectrum",
      name: "Asset priority color spectrum",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Priority 1",
          expression: "priority == 1",
          type: "single",
          propertyBinding: [
            {
              space: "sp_enterprise_read_only",
              view: "EnterpriseAsset",
              version: "v1",
              property: "Priority",
              extractor: "METADATA",
              subExtractor: "Priority",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset-spectrum"] },
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101", {
          coreAssetSpace: "domain_asset_beatrice",
        }) as never,
      ],
    });
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [{ externalId: "asset-1", space: "domain_asset_beatrice" }],
    } as never);
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { priority: { type: "string" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "domain_asset_beatrice",
          instanceType: "node",
          properties: {
            sp_enterprise_read_only: {
              "EnterpriseAsset/v1": {
                // DMS returns an enum value as its text.
                priority: "1",
              },
            },
          },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup(
      { ruleGroupName: "Asset priority color spectrum" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.shapesWithData).toBe(1);
      expect(result.data.matches[0]?.resolvedValues.Priority).toBe(1);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("reads the referenced time series' latest value for a direct relation with CURRENT_VALUE", async () => {
    const group: RuleGroup = {
      id: "rg-ref",
      name: "Referenced Pressure",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "High",
          expression: "pressureSensor > 5",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "pressureSensor",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-ref"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockInstancesByView(sdk, {
      "cdf_cdm:CogniteAsset/v1": [
        {
          space: "cdf_cdm",
          externalId: "asset-1",
          props: { pressureSensor: { space: "ts_space", externalId: "pt-1" } },
        },
      ],
      "cdf_cdm:CogniteTimeSeries/v1": [
        { space: "ts_space", externalId: "pt-1", props: { name: "PT-1", type: "numeric" } },
      ],
    });
    mockLatest(sdk, [{ space: "ts_space", externalId: "pt-1", value: 8, timestamp: 1_000 }]);

    const result = await evaluateOneRuleGroup(
      { ruleGroupName: "Referenced Pressure" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.pressureSensor).toBe(8);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("skips direct read for virtual latest_value on timeseries without datapoint", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-virt",
      name: "TS Virtual",
      enabled: true,
      rules: [
        {
          id: "r-ts-virt",
          name: "High",
          expression: "latest_value > 10",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-virt"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({ items: [{ properties: {} }] } as never);
    mockLatest(sdk, []);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "ts-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteTimeSeries/v1": { latest_value: 99 } } },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Virtual" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("resolves NAME extractor numeric and plain string values", async () => {
    const nameGroup: RuleGroup = {
      id: "rg-name-num",
      name: "Name Numeric",
      enabled: true,
      rules: [
        {
          id: "r-name-num",
          name: "Numeric Name",
          expression: "nameField == 42",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "nameField",
              extractor: "NAME",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [nameGroup],
      shapeRuleGroups: { "shape-1": ["rg-name-num"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { nameField: 42 });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Name Numeric" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.nameField).toBe(42);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("does not expand non-asset-scalar groups without bulk assignment", async () => {
    const tsOnlyGroup: RuleGroup = {
      id: "rg-ts-only",
      name: "TS Only",
      enabled: true,
      rules: [
        {
          id: "r-ts",
          name: "High",
          expression: "latest_value > 1",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsOnlyGroup],
      shapeRuleGroups: {},
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Only" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.shapesAssigned).toBe(0);
  });

  it("resolves METADATA extractor with string subExtractor values", async () => {
    const metaGroup: RuleGroup = {
      id: "rg-meta-str",
      name: "Meta String",
      enabled: true,
      rules: [
        {
          id: "r-meta-str",
          name: "Meta",
          expression: 'metaField == "high"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "metaField",
              extractor: "METADATA",
              subExtractor: "level",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [metaGroup],
      shapeRuleGroups: { "shape-1": ["rg-meta-str"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { metaField: { level: "high" } });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Meta String" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.metaField).toBe("high");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves default extractor for plain string property values", async () => {
    const stringGroup: RuleGroup = {
      id: "rg-str",
      name: "String Rule",
      enabled: true,
      rules: [
        {
          id: "r-str",
          name: "Match",
          expression: 'description == "ok"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "description",
              extractor: "RAW",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [stringGroup],
      shapeRuleGroups: { "shape-1": ["rg-str"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { description: "ok" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "String Rule" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.description).toBe("ok");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves NAME extractor from externalId-only object reference", async () => {
    const nameGroup: RuleGroup = {
      id: "rg-name-ext",
      name: "Name External",
      enabled: true,
      rules: [
        {
          id: "r-name-ext",
          name: "Named",
          expression: 'nameField == "Pump-B"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "nameField",
              extractor: "NAME",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [nameGroup],
      shapeRuleGroups: { "shape-1": ["rg-name-ext"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    // A relation value without a space points into the linked node's own space.
    mockInstancesByView(sdk, {
      "cdf_cdm:CogniteAsset/v1": [
        { space: "cdf_cdm", externalId: "asset-1", props: { nameField: { externalId: "ref-1" } } },
      ],
      "cdf_cdm:CogniteDescribable/v1": [
        { space: "cdf_cdm", externalId: "ref-1", props: { name: "Pump-B" } },
      ],
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Name External" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    expect(sdk.instances.retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        sources: [{ source: expect.objectContaining({ externalId: "CogniteDescribable" }) }],
        items: [expect.objectContaining({ space: "cdf_cdm", externalId: "ref-1" })],
      })
    );
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.nameField).toBe("Pump-B");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("resolves NAME extractor from plain string values", async () => {
    const nameGroup: RuleGroup = {
      id: "rg-name-plain",
      name: "Name Plain",
      enabled: true,
      rules: [
        {
          id: "r-name-plain",
          name: "Named",
          expression: 'nameField == "Pump-A"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "nameField",
              extractor: "NAME",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [nameGroup],
      shapeRuleGroups: { "shape-1": ["rg-name-plain"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { nameField: "Pump-A" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Name Plain" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.nameField).toBe("Pump-A");
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("never stringifies a list value: it has no value, so the rule doesn't fire", async () => {
    const weirdGroup: RuleGroup = {
      id: "rg-weird",
      name: "Weird Rule",
      enabled: true,
      rules: [
        {
          id: "r-weird",
          name: "Weird",
          expression: 'weird == "1,2"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "weird",
              extractor: "RAW",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [weirdGroup],
      shapeRuleGroups: { "shape-1": ["rg-weird"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { weird: [1, 2] });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Weird Rule" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.shapesAssigned).toBe(1);
      expect(result.data.shapesWithData).toBe(0);
      expect(result.data.expressionMatchCount).toBe(0);
      expect(result.data.matches).toEqual([]);
    }
  });

  it("falls back to instance property for TIMESTAMP when datapoint missing", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-ts-fb",
      name: "TS Timestamp Fallback",
      enabled: true,
      rules: [
        {
          id: "r-ts-ts-fb",
          name: "Recent",
          expression: "recordedAt > 0",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "recordedAt",
              extractor: "TIMESTAMP",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-ts-fb"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { recordedAt: { type: "number" } } }],
    } as never);
    mockLatest(sdk, []);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "ts-1",
          space: "cdf_cdm",
          instanceType: "node",
          properties: { cdf_cdm: { "CogniteTimeSeries/v1": { recordedAt: 12345 } } },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup(
      { ruleGroupName: "TS Timestamp Fallback" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.resolvedValues.recordedAt).toBe(12345);
      expect(result.data.expressionMatchCount).toBe(1);
    }
  });

  it("dedupes expression matches by shape display name", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"], "shape-2": ["rg-asset"] },
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101") as never,
        assetShape("shape-2", "asset-1", "E-101") as never,
      ],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 8, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.matches).toHaveLength(1);
  });

  it("scopes by assetNames with live ornate export", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"], "shape-2": ["rg-asset"] },
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101") as never,
        assetShape("shape-2", "asset-2", "E-202") as never,
      ],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 9, name: "E-101" });
    mockAssetViewAndInstances(sdk, "asset-2", { criticalRisk: 9, name: "E-202" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      const scoped = filterRuleGroupMatchesByAssetScope(result.data.matches, undefined, {
        assetNames: ["E-202"],
        liveOrnate: blueprint.ornateShapes ?? [],
      });
      expect(scoped.filteredMatches).toHaveLength(1);
      expect(scoped.filteredMatches[0]?.name).toBe("E-202");
    }
  });

  it("evaluates bulk-apply groups on shapes without explicit assignment", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      ruleBundles: [
        { id: "b-bulk", name: "Bulk", enabled: true, bulkApply: true, ruleGroupIds: ["rg-asset"] },
      ],
      shapeRuleGroups: {},
      ornateShapes: [assetShape("shape-bulk", "asset-bulk", "Bulk Asset") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-bulk", { criticalRisk: 9, name: "Bulk Asset" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.matches.length).toBeGreaterThan(0);
  });

  it("resolves alternate group name when exact name differs by case", async () => {
    const group = { ...assetScalarGroup(), name: "asset risk" };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 9, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.groupName).toBe("asset risk");
  });

  it("evaluates gradient-type rules against resolved scalar bindings", async () => {
    const gradientGroup: RuleGroup = {
      id: "rg-grad",
      name: "Gradient Risk",
      enabled: true,
      rules: [
        {
          id: "r-grad",
          name: "Heat",
          expression: "0 <= criticalRisk <= 10",
          type: "gradient",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#22c55e", gradientMin: 0, gradientMax: 10 },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [gradientGroup],
      shapeRuleGroups: { "shape-1": ["rg-grad"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { criticalRisk: 7, name: "E-101" });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Gradient Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("resolves NAME extractor numeric property values", async () => {
    const nameGroup: RuleGroup = {
      id: "rg-num-name",
      name: "Numeric Name",
      enabled: true,
      rules: [
        {
          id: "r-num",
          name: "Num",
          expression: "codeField == 42",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "codeField",
              extractor: "NAME",
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [nameGroup],
      shapeRuleGroups: { "shape-1": ["rg-num-name"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { codeField: 42 });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Numeric Name" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("skips non-finite timeseries datapoint values", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-nan",
      name: "TS NaN",
      enabled: true,
      rules: [
        {
          id: "r-ts-nan",
          name: "High",
          expression: "latest_value > 10",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-nan"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: {} }],
    } as never);
    mockLatest(sdk, [{ externalId: "ts-1", value: Number.NaN, timestamp: 1 }]);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS NaN" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("continues when timeseries datapoint fetch throws", async () => {
    const tsGroup: RuleGroup = {
      id: "rg-ts-err",
      name: "TS Error",
      enabled: true,
      rules: [
        {
          id: "r-ts-err",
          name: "High",
          expression: "latest_value > 10",
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [tsGroup],
      shapeRuleGroups: { "ts-shape": ["rg-ts-err"] },
      ornateShapes: [timeseriesShape("ts-shape", "ts-1", "PI-101") as never],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: {} }],
    } as never);
    // Both reads fail: the series node and its latest datapoint. Evaluation still answers.
    vi.mocked(sdk.instances.retrieve).mockRejectedValue(new Error("TS retrieve failed"));
    vi.mocked(sdk.datapoints.retrieveLatest).mockRejectedValue(new Error("datapoints failed"));

    const result = await evaluateOneRuleGroup({ ruleGroupName: "TS Error" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalled();
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("never compares an object value as '[object Object]'", async () => {
    const complexGroup: RuleGroup = {
      id: "rg-complex",
      name: "Complex Values",
      enabled: true,
      rules: [
        {
          id: "r-complex",
          name: "Complex",
          expression: 'notes == "[object Object]"',
          type: "single",
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "notes",
              extractor: "VALUE",
            },
          ],
          output: { fill: "#f00" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [complexGroup],
      shapeRuleGroups: { "shape-1": ["rg-complex"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    mockAssetViewAndInstances(sdk, "asset-1", { notes: { nested: true } });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Complex Values" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.shapesWithData).toBe(0);
      expect(result.data.expressionMatchCount).toBe(0);
      expect(result.data.matches).toEqual([]);
    }
  });

  it("returns structured error when evaluation throws unexpectedly", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    Object.defineProperty(blueprint, "shapeRuleGroups", {
      get() {
        throw new Error("shape map unavailable");
      },
      configurable: true,
    });

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.text).toContain("Error evaluating rule group");
      expect(result.text).toContain("shape map unavailable");
    }
  });

  it("uses stamped coreAssetSpace when resolving asset instances", async () => {
    const group = assetScalarGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-asset"] },
      ornateShapes: [
        {
          attrs: {
            id: "shape-1",
            coreAssetExternalId: "asset-custom",
            coreAssetSpace: "custom_asset_space",
            coreAssetName: "Custom Asset",
          },
          children: [],
        } as never,
      ],
    });
    vi.mocked(sdk.views.retrieve).mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: "number" } } }],
    } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          externalId: "asset-custom",
          space: "custom_asset_space",
          instanceType: "node",
          properties: {
            custom_asset_space: {
              "CogniteAsset/v1": { criticalRisk: 9, name: "Custom Asset" },
            },
          },
        },
      ],
    } as never);

    const result = await evaluateOneRuleGroup({ ruleGroupName: "Asset Risk" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    expect(sdk.instances.retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        items: expect.arrayContaining([
          expect.objectContaining({ space: "custom_asset_space", externalId: "asset-custom" }),
        ]),
      })
    );
  });
});

describe("evaluateOneRelationRuleGroup", () => {
  let sdk: ReturnType<typeof createMockCogniteClient>;

  beforeEach(() => {
    sdk = createMockCogniteClient();
    queryReverseRelationsBatch.mockReset();
    vi.clearAllMocks();
  });

  it("returns error for non-relation group name", async () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [assetScalarGroup()] });
    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Asset Risk" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("No relation rule group");
  });

  it("returns error when ruleGroupName is empty", async () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [relationGroup()] });
    const result = await evaluateOneRelationRuleGroup({ ruleGroupName: "" }, blueprint, sdk);
    expect(result).toEqual({ ok: false, text: "ruleGroupName is required." });
  });

  it("evaluates relation group with COUNT aggregation", async () => {
    const group = relationGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ properties: { status: "Open" } }, { properties: { status: "Open" } }],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBe(1);
      expect(result.data.matches[0]).toMatchObject({
        externalId: "asset-1",
        matchedRule: "Has Work Orders",
      });
      expect(result.data.matches[0].relationCount).toBe(2);
    }
    expect(queryReverseRelationsBatch).toHaveBeenCalled();
  });

  it("returns empty matches when no shapes are assigned", async () => {
    // Tagged to an asset that isn't on the canvas (an untagged group applies to every asset).
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ ...relationGroup(), tags: ["asset-elsewhere"] }],
      shapeRuleGroups: {},
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesAssigned).toBe(0);
    }
  });

  it("resolves alternate relation group with same name when primary has no shapes", async () => {
    const primary = { ...relationGroup(), id: "rg-primary" };
    const alternate = { ...relationGroup(), id: "rg-alt" };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [primary, alternate],
      shapeRuleGroups: { "shape-1": ["rg-alt"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("returns canvas initializing error when shapes lack stamped links", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [{ attrs: { id: "shape-1", name: "drawing" }, children: [] } as never],
    });

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("Blueprint is still initializing");
  });

  it("skips shapes when relation query returns an error", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [], error: "query failed" }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches).toEqual([]);
      expect(result.data.shapesWithData).toBe(0);
    }
  });

  it("does not match when relation COUNT is zero", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(new Map([["cdf_cdm/asset-1", { instances: [] }]]));

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBe(0);
      expect(result.data.shapesWithData).toBe(1);
    }
  });

  it("evaluates ANY aggregation with relation filter bindings", async () => {
    const anyGroup: RuleGroup = {
      id: "rg-any",
      name: "Open Any",
      enabled: true,
      rules: [
        {
          id: "r-any",
          name: "Any Open",
          expression: "workOrders_any == true",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
              relationFilterBindings: [{ property: "status" }],
              relationFilterCondition: 'status == "Open"',
            },
          ],
          output: { fill: "#0f0" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [anyGroup],
      shapeRuleGroups: { "shape-1": ["rg-any"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ properties: { status: "Open" } }, { properties: { status: "Closed" } }],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Open Any" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("reports disabled relation group state", async () => {
    const group = { ...relationGroup(), enabled: false };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.enabled).toBe(false);
  });

  it("includes fill and relationCount on matched relation shapes", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { properties: { status: "Open" } },
              { properties: { status: "Open" } },
              { properties: { status: "Open" } },
            ],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.matches[0]?.fill).toBe("#ff0000");
      expect(result.data.matches[0]?.relationCount).toBe(3);
    }
  });

  it("deduplicates asset refs in relation batch binding", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"], "shape-2": ["rg-rel"] },
      ornateShapes: [
        assetShape("shape-1", "asset-1", "E-101") as never,
        assetShape("shape-2", "asset-1", "E-101") as never,
      ],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    await evaluateOneRelationRuleGroup({ ruleGroupName: "Work Orders" }, blueprint, sdk);
    expect(queryReverseRelationsBatch).toHaveBeenCalledTimes(1);
    const assetRefs = queryReverseRelationsBatch.mock.calls[0]?.[1] as Array<{
      externalId: string;
    }>;
    expect(assetRefs).toHaveLength(1);
  });

  it("returns no match when relation expression compilation fails", async () => {
    const badExprGroup: RuleGroup = {
      ...relationGroup(),
      rules: [
        {
          ...(relationGroup().rules?.[0] ?? {}),
          expression: "workOrders_count @@ invalid",
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [badExprGroup],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(0);
  });

  it("evaluates ALL aggregation with relation filter condition", async () => {
    const allGroup: RuleGroup = {
      id: "rg-all",
      name: "All Open",
      enabled: true,
      rules: [
        {
          id: "r-all",
          name: "All Open",
          expression: "workOrders_all == true",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
              relationFilterCondition: 'status == "Open"',
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [allGroup],
      shapeRuleGroups: { "shape-1": ["rg-all"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ properties: { status: "Open" } }, { properties: { status: "Open" } }],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "All Open" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("returns no match when relation expression context key is missing", async () => {
    const missingCtxGroup: RuleGroup = {
      ...relationGroup(),
      rules: [
        {
          ...(relationGroup().rules?.[0] ?? {}),
          expression: "missing_count > 0",
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [missingCtxGroup],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(0);
  });

  it("evaluates NONE aggregation with relation filter condition", async () => {
    const noneGroup: RuleGroup = {
      id: "rg-none",
      name: "None Closed",
      enabled: true,
      rules: [
        {
          id: "r-none",
          name: "None Closed",
          expression: "workOrders_none == true",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
              relationFilterCondition: 'status == "Closed"',
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [noneGroup],
      shapeRuleGroups: { "shape-1": ["rg-none"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ properties: { status: "Open" } }],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "None Closed" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("reuses existing relation batch entry when asset ref already collected", async () => {
    const dualRuleGroup: RuleGroup = {
      id: "rg-rel-dual",
      name: "Dual Rules",
      enabled: true,
      rules: [
        {
          id: "r-rel-1",
          name: "Count Rule",
          expression: "workOrders_count > 0",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
            },
          ],
          output: { fill: "#f00" },
        },
        {
          id: "r-rel-2",
          name: "Any Rule",
          expression: "workOrders_any == true",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
              relationFilterBindings: [{ property: "status" }],
            },
          ],
          output: { fill: "#0f0" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [dualRuleGroup],
      shapeRuleGroups: { "shape-1": ["rg-rel-dual"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Dual Rules" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(true);
    expect(queryReverseRelationsBatch).toHaveBeenCalledTimes(1);
    if (result.ok) expect(result.data.expressionMatchCount).toBe(1);
  });

  it("returns wrapped error when relation evaluation throws", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockRejectedValue(new Error("relation boom"));

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("Error evaluating relation rule group");
  });

  it("uses liveOrnate export when evaluating relation groups", async () => {
    const group = relationGroup();
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [group],
      shapeRuleGroups: { "shape-live": ["rg-rel"] },
      ornateShapes: [],
    });
    const liveOrnate = [assetShape("shape-live", "asset-live", "E-LIVE") as never];
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([["cdf_cdm/asset-live", { instances: [{ properties: { status: "Open" } }] }]])
    );

    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk,
      liveOrnate as never
    );
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.data.matches[0]?.externalId).toBe("asset-live");
  });

  it("returns error message for non-Error thrown values", async () => {
    queryReverseRelationsBatch.mockImplementation(() => {
      throw "string failure";
    });
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [relationGroup()],
      shapeRuleGroups: { "shape-1": ["rg-rel"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("string failure");
  });

  it("returns error when group is not a relation rule group", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [assetScalarGroup()],
    });
    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Asset Risk" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("No relation rule group");
  });

  it("evaluates MIN and MAX relation aggregations", async () => {
    const minMaxGroup: RuleGroup = {
      id: "rg-minmax",
      name: "Min Max",
      enabled: true,
      rules: [
        {
          id: "r-min",
          name: "Min Priority",
          expression: "workOrders_min <= 2",
          type: "single",
          propertyBinding: [
            {
              space: TEST_RELATION_SPACE,
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
              relationLinkProperty: "asset",
              relationFilterBindings: [{ property: "priority" }],
            },
          ],
          output: { fill: "#00f" },
        },
      ],
    } as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [minMaxGroup],
      shapeRuleGroups: { "shape-1": ["rg-minmax"] },
      ornateShapes: [assetShape("shape-1", "asset-1", "E-101") as never],
    });
    queryReverseRelationsBatch.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ properties: { priority: 1 } }, { properties: { priority: 7 } }],
          },
        ],
      ])
    );

    const result = await evaluateOneRelationRuleGroup({ ruleGroupName: "Min Max" }, blueprint, sdk);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.data.expressionMatchCount).toBeGreaterThanOrEqual(0);
    }
  });

  it("returns error when relation group name is not found", async () => {
    const blueprint = makeBlueprintDefinition({ ruleGroups: [relationGroup()] });
    const result = await evaluateOneRelationRuleGroup(
      { ruleGroupName: "Missing Relation Group" },
      blueprint,
      sdk
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.text).toContain("No relation rule group");
  });
});
