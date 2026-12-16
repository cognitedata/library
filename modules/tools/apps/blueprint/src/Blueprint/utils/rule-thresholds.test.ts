import { describe, expect, it } from "vitest";

import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";

import {
  buildRuleTargeting,
  deriveShapeRuleGroups,
  ruleGroupKinds,
  ruleGroupsForShape,
} from "./rule-targeting";
import {
  extractSparklineBand,
  extractSparklineBands,
  extractSparklineRangeBoundaryThresholds,
  extractSparklineThresholds,
  filterAssetInspectorRuleGroupIds,
  filterTsInspectorRuleGroupIds,
  isActiveRuleFill,
  isAssetContextRuleGroup,
  isAssetInspectorRuleGroup,
  isAssetNamedRuleGroup,
  isComplementaryTsThresholdPair,
  isPureDatapointBindingRule,
  isRelationStyleRuleGroup,
  isTimeSeriesOrientedRule,
  isTsContextRuleGroup,
  isTsOrientedRuleGroup,
  isTsThresholdRuleGroupForSidebarAlerts,
  normalizeTsCanvasFill,
  parseNumericThresholdFromExpression,
  parseRangeExpressionBoundaries,
  pickAssetFirstAppliedRuleOutput,
  pickCanvasWinningRuleOutput,
  pickTsFirstAppliedRuleOutput,
  resolveAssetInspectorRuleGroupIds,
  resolveSparklineThresholdLines,
  resolveTsDisplayRuleGroupIds,
  resolveTsFiredRuleGroupIdsForDisplay,
  ruleFillSeverityRank,
  selectAssetFiredRuleOutputsForDisplay,
  selectTsFiredRuleOutputsForDisplay,
  shouldShowRuleForInspectorContext,
  sparklineBandFillFromRuleFill,
  sparklineBandsFromRangeBounds,
} from "./rule-thresholds";

/** Full view references, so rule targeting knows which kind of shape a rule runs on. */
const TS_BINDING = {
  space: "cdf_cdm",
  view: "CogniteTimeSeries",
  version: "v1",
  extractor: "CURRENT_VALUE",
  property: "latest_value",
};
const ASSET_BINDING = {
  space: "cdf_cdm",
  view: "CogniteAsset",
  version: "v1",
  extractor: "METADATA",
  property: "status",
};

/** A time series chip linked to `tsExternalId`. */
function tsChip(id: string, tsExternalId: string) {
  return { className: "Rect", attrs: { id, coreTimeseriesExternalId: tsExternalId } };
}

describe("parseRangeExpressionBoundaries", () => {
  it("parses exceedance expression", () => {
    expect(parseRangeExpressionBoundaries("latest_value < 50 || latest_value > 120")).toEqual({
      min: 50,
      max: 120,
    });
    expect(parseRangeExpressionBoundaries("latest_value < 20 or latest_value > 100")).toEqual({
      min: 20,
      max: 100,
    });
  });

  it("ruleHasTsThresholdExpression accepts latest_value range with or", () => {
    const group = {
      id: "rg-range",
      rules: [
        {
          type: "single",
          expression: "latest_value < 20 or latest_value > 100",
          propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
        },
      ],
    } as never;
    expect(isTsThresholdRuleGroupForSidebarAlerts(group)).toBe(true);
  });

  it("parses in-range expression", () => {
    expect(parseRangeExpressionBoundaries("latest_value >= 50 && latest_value <= 120")).toEqual({
      min: 50,
      max: 120,
    });
  });

  it("returns null for single-threshold min rule", () => {
    expect(parseRangeExpressionBoundaries("latest_value < 100")).toBeNull();
  });

  it("returns null for single-threshold max rule", () => {
    expect(parseRangeExpressionBoundaries("latest_value > 250")).toBeNull();
  });
});

describe("parseNumericThresholdFromExpression", () => {
  it("still parses simple comparisons", () => {
    expect(parseNumericThresholdFromExpression("latest_value < 100")).toBe(100);
  });

  it("returns null for empty expression", () => {
    expect(parseNumericThresholdFromExpression("")).toBeNull();
  });
});

describe("extractSparklineThresholds null inputs", () => {
  it("returns empty array when blueprint is undefined", () => {
    expect(extractSparklineThresholds(undefined, "shape-1")).toEqual([]);
  });
});

describe("isTsOrientedRuleGroup", () => {
  it("detects TS-oriented groups from CURRENT_VALUE bindings", () => {
    expect(
      isTsOrientedRuleGroup({
        id: "rg-ts",
        rules: [{ propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }] }],
      } as never)
    ).toBe(true);
    expect(isTsOrientedRuleGroup({ id: "rg-asset", rules: [] } as never)).toBe(false);
  });
});

describe("extractSparklineBand", () => {
  const shapeId = "ts-1";
  const tsExt = "PT-101";
  const inRangeBandFill = sparklineBandFillFromRuleFill("#22c55e")!;

  const rangeGroup = {
    id: "rg-range",
    enabled: true,
    tags: [tsExt],
    rules: [
      {
        id: "r-exceed",
        type: "single",
        expression: "latest_value < 50 || latest_value > 120",
        output: { fill: "#ef4444" },
        propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
      },
      {
        id: "r-within",
        type: "single",
        expression: "latest_value >= 50 && latest_value <= 120",
        output: { fill: "#22c55e" },
        propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
      },
    ],
  } as unknown as RuleGroup;

  const minOnlyGroup = {
    id: "rg-min",
    enabled: true,
    tags: [tsExt],
    rules: [
      {
        id: "r-min",
        type: "single",
        expression: "latest_value < 10",
        propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
      },
    ],
  } as unknown as RuleGroup;

  // A linked shape's assignments are derived from scope: every group here is tagged with its series.
  const blueprint = (groups: RuleGroup[]) =>
    ({
      ruleGroups: groups,
      shapeRuleGroups: { [shapeId]: groups.map((g) => g.id) },
    }) as unknown as BlueprintDefinition;

  it("returns band for range rule group linked by tag", () => {
    const band = extractSparklineBand(blueprint([rangeGroup]), shapeId, tsExt);
    expect(band).toEqual({
      lo: 50,
      hi: 120,
      fill: inRangeBandFill,
    });
  });

  it("does not return band when range rule group is toggled off", () => {
    const disabledRangeGroup = {
      id: "rg-range-off",
      enabled: false,
      tags: [tsExt],
      rules: [
        {
          id: "r-exceed",
          type: "single",
          expression: "latest_value < 20 or latest_value > 100",
          output: { fill: "#ef4444" },
        },
        {
          id: "r-within",
          type: "single",
          expression: "latest_value >= 20 and latest_value <= 100",
          output: { fill: "#22c55e" },
        },
      ],
    } as unknown as RuleGroup;
    expect(extractSparklineBand(blueprint([disabledRangeGroup]), shapeId, tsExt)).toBeNull();
    expect(extractSparklineBands(blueprint([disabledRangeGroup]), shapeId, tsExt)).toEqual([]);
  });

  it("returns null from firing output when group is missing from blueprint", () => {
    const band = extractSparklineBand(blueprint([]), shapeId, tsExt, [
      { id: "rg-missing", expression: "latest_value < 20 or latest_value > 100", fill: "#ef4444" },
    ]);
    expect(band).toBeNull();
  });

  it("returns null for single-threshold group", () => {
    expect(extractSparklineBand(blueprint([minOnlyGroup]), shapeId, tsExt)).toBeNull();
  });

  it("returns band when range rule has no propertyBinding (DMS load gap)", () => {
    const groupNoBindings = {
      id: "rg-range-nb",
      enabled: true,
      tags: [tsExt],
      rules: [
        {
          id: "r-exceed",
          type: "single",
          expression: "latest_value < 50 || latest_value > 120",
          output: { fill: "#ef4444" },
        },
        {
          id: "r-within",
          type: "single",
          expression: "latest_value >= 50 && latest_value <= 120",
          output: { fill: "#22c55e" },
        },
      ],
    } as unknown as RuleGroup;
    const band = extractSparklineBand(blueprint([groupNoBindings]), shapeId, tsExt);
    expect(band).toEqual({ lo: 50, hi: 120, fill: inRangeBandFill });
  });
});

describe("sparklineBandsFromRangeBounds", () => {
  const inRangeBandFill = sparklineBandFillFromRuleFill("#22c55e")!;
  const exceedanceBandFill = sparklineBandFillFromRuleFill("#ef4444")!;

  it("returns exceedance and in-range bands using rule fills", () => {
    const bands = sparklineBandsFromRangeBounds(
      { min: 20, max: 100 },
      { exceedance: exceedanceBandFill, inRange: inRangeBandFill }
    );
    expect(bands).toHaveLength(3);
    expect(bands[0]).toEqual({
      lo: Number.NEGATIVE_INFINITY,
      hi: 20,
      fill: exceedanceBandFill,
    });
    expect(bands[1]).toEqual({
      lo: 100,
      hi: Number.POSITIVE_INFINITY,
      fill: exceedanceBandFill,
    });
    expect(bands[2]).toEqual({
      lo: 20,
      hi: 100,
      fill: inRangeBandFill,
    });
  });
});

describe("extractSparklineBands", () => {
  const shapeId = "ts-1";
  const tsExt = "PT-101";
  const exceedanceBandFill = sparklineBandFillFromRuleFill("#ef4444")!;

  it("returns exceedance and in-range bands for assigned range group", () => {
    const rangeGroup = {
      id: "rg-range",
      enabled: true,
      tags: [tsExt],
      rules: [
        {
          id: "r-exceed",
          type: "single",
          expression: "latest_value < 20 or latest_value > 100",
          output: { fill: "#ef4444" },
        },
        {
          id: "r-within",
          type: "single",
          expression: "latest_value >= 20 and latest_value <= 100",
          output: { fill: "#22c55e" },
        },
      ],
    } as unknown as RuleGroup;
    const bands = extractSparklineBands(
      {
        ruleGroups: [rangeGroup],
        shapeRuleGroups: { [shapeId]: [rangeGroup.id] },
      } as unknown as BlueprintDefinition,
      shapeId,
      tsExt
    );
    expect(bands).toHaveLength(3);
    expect(bands.filter((b) => b.fill === exceedanceBandFill)).toHaveLength(2);
  });
});

describe("extractSparklineThresholds", () => {
  const shapeId = "ts-1";
  const tsExt = "PT-101";

  const minOnlyGroup = {
    id: "rg-min",
    enabled: true,
    tags: [tsExt],
    rules: [
      {
        id: "r-min",
        type: "single",
        expression: "latest_value < 10",
        propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
      },
      {
        id: "r-max",
        type: "single",
        expression: "latest_value >= 10",
        propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
      },
    ],
  } as unknown as RuleGroup;

  // A linked shape's assignments are derived from scope: every group here is tagged with its series.
  const blueprint = (groups: RuleGroup[]) =>
    ({
      ruleGroups: groups,
      shapeRuleGroups: { [shapeId]: groups.map((g) => g.id) },
    }) as unknown as BlueprintDefinition;

  it("does not read thresholds from toggled-off assigned groups", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-min-off",
          enabled: false,
          tags: [tsExt],
          rules: [
            {
              type: "single",
              expression: "latest_value < 20",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { [shapeId]: ["rg-min-off"] },
    } as unknown as BlueprintDefinition;
    expect(extractSparklineThresholds(blueprint, shapeId, undefined, tsExt)).toEqual([]);
  });

  it("draws threshold from canvas-winning output", () => {
    const thresholds = extractSparklineThresholds(
      blueprint([minOnlyGroup]),
      shapeId,
      [{ id: "rg-min", expression: "latest_value < 10", fill: "#ef4444" }],
      tsExt
    );
    expect(thresholds).toEqual([{ value: 10, color: "#000000", label: "10.00" }]);
  });

  it("falls back to assigned group config when ruleOutputs are missing", () => {
    const thresholds = extractSparklineThresholds(
      blueprint([minOnlyGroup]),
      shapeId,
      undefined,
      tsExt
    );
    expect(thresholds).toEqual([{ value: 10, color: "#000000", label: "10.00" }]);
  });

  it("falls back when winning rule lacks propertyBinding on stored definition", () => {
    const groupNoBindings = {
      id: "rg-min-nb",
      enabled: true,
      tags: [tsExt],
      rules: [
        { id: "r1", type: "single", expression: "latest_value > 250" },
        { id: "r2", type: "single", expression: "latest_value <= 250" },
      ],
    } as unknown as RuleGroup;
    const thresholds = extractSparklineThresholds(
      blueprint([groupNoBindings]),
      shapeId,
      [{ id: "rg-min-nb", expression: "latest_value > 250", fill: "#ef4444" }],
      tsExt
    );
    expect(thresholds).toEqual([{ value: 250, color: "#000000", label: "250.00" }]);
  });

  it("returns no dashed lines for range groups (band handles visualization)", () => {
    const rangeGroup = {
      id: "rg-range",
      enabled: true,
      tags: [tsExt],
      rules: [
        {
          id: "r-exceed",
          type: "single",
          expression: "latest_value < 50 || latest_value > 120",
        },
      ],
    } as unknown as RuleGroup;
    const thresholds = extractSparklineThresholds(
      blueprint([rangeGroup]),
      shapeId,
      [{ id: "rg-range", expression: "latest_value < 50 || latest_value > 120", fill: "#ef4444" }],
      tsExt
    );
    expect(thresholds).toEqual([]);
  });
});

describe("resolveTsDisplayRuleGroupIds — bulk-fired groups", () => {
  const shapeId = "ts-shape-1";
  const tsExt = "SITE_A.L4.CO.FN8AX247";

  it("includes bulk-applied group ids from canvas rule outputs when not persisted or tagged", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-355",
          enabled: true,
          tags: [],
          rules: [
            { type: "single", expression: "latest_value <= 8", output: { fill: "#22c55e" } },
            { type: "single", expression: "latest_value > 8", output: { fill: "#ef4444" } },
          ],
        },
      ],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const ids = resolveTsDisplayRuleGroupIds(blueprint, shapeId, tsExt, [
      { id: "rg-355", expression: "latest_value <= 8", fill: "#22c55e" },
    ]);
    expect(ids).toEqual(["rg-355"]);
  });
});

describe("extractSparklineThresholds — bulk-fired group", () => {
  it("parses threshold from sibling rule when winning expression is the in-range branch", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-max",
          enabled: true,
          rules: [
            { type: "single", expression: "latest_value <= 8" },
            { type: "single", expression: "latest_value > 8" },
          ],
        },
      ],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const lines = extractSparklineThresholds(blueprint, "ts-1", [
      { id: "rg-max", expression: "latest_value <= 8", fill: "#22c55e" },
    ]);
    expect(lines).toHaveLength(1);
    expect(lines[0]?.value).toBe(8);
  });

  it("skips sparkline thresholds when group.enabled is false", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-disabled",
          enabled: false,
          rules: [{ expression: "latest_value <= 80" }],
        },
      ],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const lines = extractSparklineThresholds(blueprint, "ts-1", [
      { id: "rg-disabled", expression: "latest_value <= 80", fill: "#22c55e" },
    ]);
    expect(lines).toEqual([]);
  });
});

describe("filterAssetInspectorRuleGroupIds", () => {
  const blueprint = {
    ruleGroups: [
      {
        id: "rg-ts",
        tags: [],
        rules: [{ propertyBinding: [{ extractor: "CURRENT_VALUE" }] }],
      },
      {
        id: "rg-relation-fired",
        tags: [],
        rules: [
          {
            propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }],
            expression: "activities_any == true",
          },
        ],
      },
      {
        id: "rg-relation-idle",
        tags: [],
        rules: [
          {
            propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }],
            expression: "activities_any == true",
          },
        ],
      },
      {
        id: "rg-scalar",
        tags: [],
        rules: [{ propertyBinding: [{ extractor: "METADATA", view: "Asset" }] }],
      },
    ],
  } as unknown as BlueprintDefinition;

  it("drops TS, relation, and idle groups; keeps asset-context rules with eval", () => {
    const assetSpectrumBlueprint = {
      ruleGroups: [
        ...blueprint.ruleGroups!,
        {
          id: "rg-asset-spectrum",
          name: "Asset priority color spectrum",
          tags: [],
          rules: [{ propertyBinding: [{ extractor: "CURRENT_VALUE" }] }],
        },
      ],
    } as unknown as BlueprintDefinition;
    const ids = filterAssetInspectorRuleGroupIds(
      assetSpectrumBlueprint,
      ["rg-ts", "rg-relation-fired", "rg-relation-idle", "rg-scalar", "rg-asset-spectrum"],
      [
        { id: "rg-relation-fired", expression: "activities_any == true", fill: "#ef4444" },
        { id: "rg-scalar", expression: "status == 1", fill: "#ef4444" },
        { id: "rg-asset-spectrum", expression: "priority == 1", fill: "#ef4444" },
        { id: "rg-ts", expression: "latest_value > 100", fill: "#ef4444" },
      ]
    );
    expect(ids).toEqual(["rg-scalar", "rg-asset-spectrum"]);
  });

  it("includes asset-context scalar groups from eval when missing from shapeRuleGroups", () => {
    const ids = filterAssetInspectorRuleGroupIds(
      blueprint,
      ["rg-ts"],
      [{ id: "rg-scalar", expression: "status == 1", fill: "#ef4444" }]
    );
    expect(ids).toEqual(["rg-scalar"]);
  });
});

describe("selectAssetFiredRuleOutputsForDisplay — relation and TS-only groups", () => {
  const shapeId = "asset-shape-1";
  const relationGroupId = "rg-relation";
  const tsGroupId = "rg-ts";

  const blueprint = {
    ruleGroups: [
      {
        id: tsGroupId,
        name: "TS Exceedance",
        enabled: true,
        rules: [{ propertyBinding: [{ extractor: "CURRENT_VALUE" }] }],
      },
      {
        id: relationGroupId,
        name: "Work orders with CAN status red, otherwise green",
        enabled: true,
        rules: [{ propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }] }],
      },
    ],
    shapeRuleGroups: { [shapeId]: [tsGroupId, relationGroupId] },
  } as unknown as BlueprintDefinition;

  it("returns relation output and excludes TS-only group", () => {
    const outputs = selectAssetFiredRuleOutputsForDisplay(blueprint, shapeId, [
      { id: tsGroupId, expression: "latest_value > 100" },
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual([relationGroupId]);
  });

  it("shows firing output when Recoil group.enabled is stale false", () => {
    const staleBlueprint = {
      ...blueprint,
      ruleGroups: [{ ...blueprint.ruleGroups![1]!, enabled: false } as unknown as RuleGroup],
    };
    const outputs = selectAssetFiredRuleOutputsForDisplay(staleBlueprint, shapeId, [
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual([relationGroupId]);
  });
});
describe("selectAssetFiredRuleOutputsForDisplay", () => {
  const shapeId = "asset-shape-1";
  const relationGroupId = "rg-relation";
  const assetGroupId = "rg-asset";

  const blueprint = {
    ruleGroups: [
      {
        id: assetGroupId,
        name: "Material group",
        enabled: true,
        displayOrder: 1,
        rules: [{ propertyBinding: [{ extractor: "METADATA", property: "materialGroup" }] }],
      },
      {
        id: relationGroupId,
        name: "Work orders with CAN status red, otherwise green",
        enabled: true,
        displayOrder: 0,
        rules: [{ propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }] }],
      },
    ],
    shapeRuleGroups: { [shapeId]: [assetGroupId, relationGroupId] },
  } as unknown as BlueprintDefinition;

  it("returns asset-context fired outputs sorted by severity then displayOrder", () => {
    const outputs = selectAssetFiredRuleOutputsForDisplay(blueprint, shapeId, [
      { id: assetGroupId, expression: "materialGroup == Carbon Steel", fill: "#22c55e" },
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual([relationGroupId, assetGroupId]);
  });

  it("pickAssetFirstAppliedRuleOutput returns first after severity sort", () => {
    const first = pickAssetFirstAppliedRuleOutput(blueprint, shapeId, [
      { id: assetGroupId, expression: "materialGroup == Carbon Steel", fill: "#22c55e" },
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(first?.id).toBe(relationGroupId);
    expect(first?.fill).toBe("#ef4444");
  });

  it("lists the groups evaluation ran for a shape without stored assignments (an annotation box)", () => {
    // A diagram annotation box gets its groups from the group's scope, never from shapeRuleGroups.
    const boxId = "annotation-1-shape-file-1";
    const outputs = selectAssetFiredRuleOutputsForDisplay(blueprint, boxId, [
      { id: assetGroupId, expression: "materialGroup == Carbon Steel", fill: "#22c55e" },
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual([relationGroupId, assetGroupId]);
    expect(
      pickAssetFirstAppliedRuleOutput(blueprint, boxId, [
        { id: assetGroupId, expression: "materialGroup == Carbon Steel", fill: "#22c55e" },
      ])?.id
    ).toBe(assetGroupId);
  });

  it("excludes TS-only groups and outputs without active fill", () => {
    const mixedBlueprint = {
      ruleGroups: [
        {
          id: "rg-ts",
          name: "TS Exceedance",
          enabled: true,
          displayOrder: 0,
          rules: [{ propertyBinding: [{ extractor: "CURRENT_VALUE" }] }],
        },
        {
          id: relationGroupId,
          name: "Work orders with CAN status red, otherwise green",
          enabled: true,
          displayOrder: 1,
          rules: [{ propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }] }],
        },
      ],
      shapeRuleGroups: { [shapeId]: ["rg-ts", relationGroupId] },
    } as unknown as BlueprintDefinition;

    const outputs = selectAssetFiredRuleOutputsForDisplay(mixedBlueprint, shapeId, [
      { id: "rg-ts", expression: "latest_value > 100" },
      { id: relationGroupId, expression: "activities_any == true", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual([relationGroupId]);
  });
});

describe("filterTsInspectorRuleGroupIds", () => {
  const tsExt = "site:dmts:123";
  const blueprint = {
    ruleGroups: [
      { id: "rg-ts", tags: [], rules: [{ propertyBinding: [TS_BINDING] }] },
      {
        id: "rg-asset-spectrum",
        name: "Asset priority color spectrum",
        tags: [],
        rules: [{ propertyBinding: [TS_BINDING] }],
      },
      {
        id: "rg-relation",
        tags: [],
        rules: [
          {
            propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }],
            expression: "activities_any == true",
          },
        ],
      },
    ],
  } as unknown as BlueprintDefinition;

  it("keeps the candidates scope chose, minus relation groups and unknown ids", () => {
    // Candidates are the shape's derived assignments: names don't decide anything any more.
    expect(
      filterTsInspectorRuleGroupIds(
        blueprint,
        ["rg-ts", "rg-asset-spectrum", "rg-relation", "rg-gone"],
        tsExt,
        []
      )
    ).toEqual(["rg-ts", "rg-asset-spectrum"]);
  });
});

describe("rule targeting — which groups reach a time series shape", () => {
  const tsExt = "site:dmts:123";
  const groups = [
    { id: "rg-ts-all", tags: [], rules: [{ propertyBinding: [TS_BINDING] }] },
    { id: "rg-ts-tagged", tags: [tsExt], rules: [{ propertyBinding: [TS_BINDING] }] },
    { id: "rg-ts-foreign", tags: ["other-ts"], rules: [{ propertyBinding: [TS_BINDING] }] },
    { id: "rg-asset", tags: [], rules: [{ propertyBinding: [ASSET_BINDING] }] },
    { id: "rg-asset-tagged", tags: [tsExt], rules: [{ propertyBinding: [ASSET_BINDING] }] },
    {
      id: "rg-asset-named",
      name: "Asset priority color spectrum",
      tags: [],
      rules: [{ propertyBinding: [TS_BINDING] }],
    },
  ] as unknown as RuleGroup[];
  const targeting = buildRuleTargeting({ ruleGroups: groups, ruleBundles: [] }, undefined);

  it("gets untagged and tag-matched time series groups; never asset groups or a foreign tag", () => {
    expect(
      ruleGroupsForShape(targeting, { kind: "timeseries", externalId: tsExt }, ["rg-asset"])
    ).toEqual(["rg-ts-all", "rg-ts-tagged", "rg-asset-named"]);
  });

  it("does not give an asset group tagged with the series id to the series", () => {
    expect(
      ruleGroupsForShape(targeting, { kind: "timeseries", externalId: tsExt }, [])
    ).not.toContain("rg-asset-tagged");
  });

  it("gives an unlinked shape only its stored, known assignments", () => {
    expect(ruleGroupsForShape(targeting, undefined, ["rg-asset", "rg-gone", "rg-asset"])).toEqual([
      "rg-asset",
    ]);
  });
});
describe("resolveSparklineThresholdLines", () => {
  const shapeId = "ts-1";
  const tsExt = "PT-101";
  const band = { lo: 50, hi: 120, fill: "rgba(34, 197, 94, 0.15)" };

  it("uses range boundary lines when single-limit extraction is empty", () => {
    const lines = resolveSparklineThresholdLines(
      { ruleGroups: [], shapeRuleGroups: {} } as unknown as BlueprintDefinition,
      shapeId,
      [{ id: "rg", expression: "latest_value < 50 || latest_value > 120", fill: "#ef4444" }],
      tsExt,
      band
    );
    expect(lines).toHaveLength(2);
    expect(lines.map((l) => l.value)).toEqual([50, 120]);
  });
});

describe("isComplementaryTsThresholdPair", () => {
  it("detects range-schema pair", () => {
    expect(
      isComplementaryTsThresholdPair({
        rules: [
          {
            type: "single",
            expression: "latest_value < 50 || latest_value > 120",
            output: { fill: "#ef4444" },
          },
          {
            type: "single",
            expression: "latest_value >= 50 && latest_value <= 120",
            output: { fill: "#22c55e" },
          },
        ],
      })
    ).toBe(true);
  });

  it("detects legacy min pair", () => {
    expect(
      isComplementaryTsThresholdPair({
        rules: [
          { type: "single", expression: "latest_value < 230", output: { fill: "#ef4444" } },
          { type: "single", expression: "latest_value >= 230", output: { fill: "#22c55e" } },
        ],
      })
    ).toBe(true);
  });

  it("returns false for generic two-rule group without threshold expressions", () => {
    expect(
      isComplementaryTsThresholdPair({
        rules: [{ id: "a" }, { id: "b" }],
      })
    ).toBe(false);
  });
});

describe("selectTsFiredRuleOutputsForDisplay — range rules", () => {
  const shapeId = "ts-1";
  const tsExt = "PT-101";

  const blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups"> = {
    ruleGroups: [
      {
        id: "rg-range",
        enabled: true,
        tags: [tsExt],
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "latest_value < 50 || latest_value > 120",
            propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
          },
        ],
      } as unknown as RuleGroup,
    ],
    shapeRuleGroups: { [shapeId]: ["rg-range"] },
  };

  it("includes fired range exceedance output", () => {
    const outputs = selectTsFiredRuleOutputsForDisplay(blueprint, shapeId, tsExt, [
      {
        id: "rg-range",
        expression: "latest_value < 50 || latest_value > 120",
        fill: "#ef4444",
      },
    ]);
    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.expression).toContain("||");
  });
});
describe("deriveShapeRuleGroups — a new chip gets its series' scope", () => {
  const tsExt = "ts-abc";
  const ruleGroups = [
    { id: "rg-tagged", enabled: false, tags: [tsExt], rules: [{ propertyBinding: [TS_BINDING] }] },
    { id: "rg-all", enabled: false, tags: [], rules: [{ propertyBinding: [TS_BINDING] }] },
    {
      id: "rg-other",
      enabled: true,
      tags: ["other-ts"],
      rules: [{ propertyBinding: [TS_BINDING] }],
    },
  ] as unknown as RuleGroup[];

  it("derives the groups scoped to the chip's series, whatever the peers or toggles hold", () => {
    const blueprint = {
      ruleGroups,
      ruleBundles: [],
      // A peer on another series carries a foreign group; nothing is copied from it.
      shapeRuleGroups: { "peer-ts": ["rg-other"], "deleted-shape-id": ["rg-tagged"] },
      ornateShapes: [tsChip("peer-ts", "other-ts"), tsChip("new-ts-shape", tsExt)],
    } as unknown as BlueprintDefinition;
    const next = deriveShapeRuleGroups(blueprint, undefined);
    expect(next["new-ts-shape"]).toEqual(["rg-tagged", "rg-all"]);
    expect(next["peer-ts"]).toEqual(["rg-all", "rg-other"]);
  });

  it("returns the stored map itself when every chip already has its derived groups", () => {
    const stored = { "new-ts-shape": ["rg-tagged", "rg-all"] };
    const blueprint = {
      ruleGroups,
      ruleBundles: [],
      shapeRuleGroups: stored,
      ornateShapes: [tsChip("new-ts-shape", tsExt)],
    } as unknown as BlueprintDefinition;
    expect(deriveShapeRuleGroups(blueprint, undefined)).toBe(stored);
  });
});
describe("inspector and rule group classification helpers", () => {
  const tsRule = {
    propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
  };
  const assetRule = {
    propertyBinding: [{ extractor: "METADATA", view: "CogniteAsset", property: "status" }],
  };
  const relationRule = {
    propertyBinding: [{ extractor: "METADATA", view: "WorkOrder", property: "workOrders" }],
    expression: "workOrders_any == true",
  };

  it("classifies TS vs asset inspector visibility", () => {
    expect(isTimeSeriesOrientedRule(tsRule as never)).toBe(true);
    expect(isPureDatapointBindingRule(tsRule as never)).toBe(true);
    expect(shouldShowRuleForInspectorContext(tsRule as never, "Time Series")).toBe(true);
    expect(shouldShowRuleForInspectorContext(tsRule as never, "Asset")).toBe(false);
    expect(shouldShowRuleForInspectorContext(assetRule as never, "Asset")).toBe(true);
    expect(shouldShowRuleForInspectorContext(assetRule as never, undefined)).toBe(true);
  });

  it("classifies relation and asset groups", () => {
    const relationGroup = {
      id: "rg-rel",
      name: "Relation",
      rules: [relationRule],
    } as never;
    const scalarGroup = {
      id: "rg-scalar",
      name: "Asset status",
      rules: [assetRule],
    } as never;
    expect(isRelationStyleRuleGroup(relationGroup)).toBe(true);
    expect(isAssetInspectorRuleGroup(scalarGroup)).toBe(true);
    // Which shapes a group runs on comes from its bindings' views (rule targeting).
    expect([
      ...ruleGroupKinds({ rules: [{ propertyBinding: [ASSET_BINDING] }] } as never, undefined),
    ]).not.toContain("timeseries");
    expect([
      ...ruleGroupKinds({ rules: [{ propertyBinding: [TS_BINDING] }] } as never, undefined),
    ]).toEqual(["timeseries"]);
  });
});

describe("fill helpers", () => {
  it("normalizes rgba fills and detects active fills", () => {
    expect(normalizeTsCanvasFill("rgba(34, 197, 94, 0.25)")).toBe("rgb(34,197,94)");
    expect(isActiveRuleFill("#22c55e")).toBe(true);
    expect(isActiveRuleFill("transparent")).toBe(false);
    expect(isActiveRuleFill("rgba(255,255,255, 0.8)")).toBe(false);
  });

  it("pickCanvasWinningRuleOutput returns last active fill", () => {
    const winner = pickCanvasWinningRuleOutput([
      { id: "g1", fill: "#22c55e" },
      { id: "g2", fill: "#ef4444" },
      { id: "g3", error: "fail" },
    ]);
    expect(winner?.id).toBe("g2");
  });
});

describe("TS display helpers", () => {
  const blueprint = {
    ruleGroups: [
      {
        id: "rg-1",
        enabled: true,
        tags: ["ts-1"],
        rules: [
          {
            type: "single",
            expression: "latest_value > 10",
            propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
          },
        ],
      },
    ],
    shapeRuleGroups: { "shape-1": ["rg-1"] },
  } as unknown as BlueprintDefinition;

  it("selectTsFiredRuleOutputsForDisplay normalizes applied fills", () => {
    const outputs = selectTsFiredRuleOutputsForDisplay(blueprint, "shape-1", "ts-1", [
      { id: "rg-1", expression: "latest_value > 10", fill: "rgba(34, 197, 94, 0.25)" },
    ]);
    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.fill).toBe("rgb(34,197,94)");
  });

  it("selectTsFiredRuleOutputsForDisplay returns all applied fired rules", () => {
    const multiBlueprint = {
      ruleGroups: [
        {
          id: "rg-1",
          enabled: true,
          displayOrder: 0,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 1,
              expression: "latest_value > 10",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-2",
          enabled: true,
          displayOrder: 1,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 2,
              expression: "latest_value < 100",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-1", "rg-2"] },
    } as unknown as BlueprintDefinition;

    const outputs = selectTsFiredRuleOutputsForDisplay(multiBlueprint, "shape-1", "ts-1", [
      { id: "rg-1", expression: "latest_value > 10", fill: "rgba(34, 197, 94, 0.25)" },
      { id: "rg-2", expression: "latest_value < 100", fill: "rgba(239, 68, 68, 0.25)" },
    ]);
    expect(outputs).toHaveLength(2);
    expect(outputs.map((o) => o.id)).toEqual(["rg-2", "rg-1"]);
    expect(outputs[0]?.fill).toBe("rgb(239,68,68)");
    expect(outputs[1]?.fill).toBe("rgb(34,197,94)");
  });

  it("selectTsFiredRuleOutputsForDisplay sorts by group displayOrder regardless of eval order", () => {
    const multiBlueprint = {
      ruleGroups: [
        {
          id: "rg-1301",
          enabled: true,
          displayOrder: 0,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 0,
              expression: "latest_value <= 95",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-1802",
          enabled: true,
          displayOrder: 1,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 0,
              expression: "latest_value >= 20",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-1301", "rg-1802"] },
    } as unknown as BlueprintDefinition;

    const outputs = selectTsFiredRuleOutputsForDisplay(multiBlueprint, "shape-1", "ts-1", [
      { id: "rg-1802", expression: "latest_value >= 20", fill: "#22c55e" },
      { id: "rg-1301", expression: "latest_value <= 95", fill: "#22c55e" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual(["rg-1301", "rg-1802"]);
  });

  it("pickTsFirstAppliedRuleOutput returns most severe fill, then displayOrder", () => {
    const multiBlueprint = {
      ruleGroups: [
        {
          id: "rg-a",
          enabled: true,
          displayOrder: 0,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value > 10",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-b",
          enabled: true,
          displayOrder: 1,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value < 100",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-a", "rg-b"] },
    } as unknown as BlueprintDefinition;

    const first = pickTsFirstAppliedRuleOutput(multiBlueprint, "shape-1", "ts-1", [
      { id: "rg-b", expression: "latest_value < 100", fill: "#ef4444" },
      { id: "rg-a", expression: "latest_value > 10", fill: "#22c55e" },
    ]);
    expect(first?.id).toBe("rg-b");
    expect(first?.fill).toBe("#ef4444");
  });

  it("selectTsFiredRuleOutputsForDisplay sorts red ahead of lower displayOrder green", () => {
    const multiBlueprint = {
      ruleGroups: [
        {
          id: "rg-green",
          enabled: true,
          displayOrder: 0,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 0,
              expression: "latest_value > 10",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-red",
          enabled: true,
          displayOrder: 5,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 0,
              expression: "latest_value < 5",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-green", "rg-red"] },
    } as unknown as BlueprintDefinition;

    const outputs = selectTsFiredRuleOutputsForDisplay(multiBlueprint, "shape-1", "ts-1", [
      { id: "rg-green", expression: "latest_value > 10", fill: "#22c55e" },
      { id: "rg-red", expression: "latest_value < 5", fill: "#ef4444" },
    ]);
    expect(outputs.map((o) => o.id)).toEqual(["rg-red", "rg-green"]);
  });

  it("resolveTsFiredRuleGroupIdsForDisplay returns ids from display outputs", () => {
    expect(
      resolveTsFiredRuleGroupIdsForDisplay(blueprint, "shape-1", "ts-1", [
        { id: "rg-1", expression: "latest_value > 10", fill: "#22c55e" },
      ])
    ).toEqual(["rg-1"]);
  });
});

describe("deriveShapeRuleGroups — time series chips keep only their scope", () => {
  it("strips a group tagged for another series from a chip on load", () => {
    const tsExt = "SITE_A.L4.CO.FNCLL601";
    const tagged1301 = "rg-1301";
    const tagged556 = "rg-556";
    const tsShapeId = "ts-shape-1";
    const blueprint = {
      ruleGroups: [
        { id: tagged1301, tags: [tsExt], rules: [{ propertyBinding: [TS_BINDING] }] },
        {
          id: tagged556,
          tags: ["SITE_A.L4.CO.FNNHD230"],
          rules: [{ propertyBinding: [TS_BINDING] }],
        },
      ],
      ruleBundles: [],
      ornateShapes: [tsChip(tsShapeId, tsExt)],
      shapeRuleGroups: { [tsShapeId]: [tagged1301, tagged556] },
    } as unknown as BlueprintDefinition;

    expect(deriveShapeRuleGroups(blueprint, undefined)).toEqual({ [tsShapeId]: [tagged1301] });
  });

  it("adds a tag-matched group to a chip without an entry, and drops an entry nothing matches", () => {
    const blueprint = {
      ruleGroups: [
        { id: "rg-1", tags: ["ts-1"], rules: [{ propertyBinding: [TS_BINDING] }] },
        { id: "rg-stale", tags: ["other-ts"], rules: [{ propertyBinding: [TS_BINDING] }] },
      ],
      ruleBundles: [],
      ornateShapes: [tsChip("shape-1", "ts-1"), tsChip("shape-2", "ts-2")],
      shapeRuleGroups: { "shape-2": ["rg-stale"] },
    } as unknown as BlueprintDefinition;

    expect(deriveShapeRuleGroups(blueprint, undefined)).toEqual({ "shape-1": ["rg-1"] });
  });
});
describe("extractSparklineRangeBoundaryThresholds", () => {
  it("returns dashed boundary lines from band", () => {
    const lines = extractSparklineRangeBoundaryThresholds({ lo: 10, hi: 20, fill: "green" });
    expect(lines.map((l) => l.value)).toEqual([10, 20]);
  });
});

describe("additional rule group classifiers", () => {
  const assetRule = {
    propertyBinding: [{ extractor: "METADATA", view: "CogniteAsset", property: "status" }],
  };
  const tsRule = {
    propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
  };

  it("classifies asset-named and TS context groups", () => {
    expect(
      isAssetNamedRuleGroup({
        id: "g1",
        name: "Asset priority",
        rules: [assetRule],
      } as never)
    ).toBe(true);
    expect(
      isTsContextRuleGroup({
        id: "g-ts",
        rules: [tsRule],
      } as never)
    ).toBe(true);
  });

  it("parseNumericThresholdFromExpression handles reverse operand order", () => {
    expect(parseNumericThresholdFromExpression("100 < latest_value")).toBe(100);
  });

  it("selectAssetFiredRuleOutputsForDisplay skips disabled groups without active fill", () => {
    const shapeId = "asset-shape";
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-1",
          enabled: false,
          rules: [assetRule],
        },
      ],
      shapeRuleGroups: { [shapeId]: ["rg-1"] },
    } as unknown as BlueprintDefinition;
    expect(
      selectAssetFiredRuleOutputsForDisplay(blueprint, shapeId, [
        { id: "rg-1", expression: "status == 1" },
      ])
    ).toEqual([]);
  });
});

describe("inspector context and binding classifiers", () => {
  const tsRule = {
    propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
    expression: "latest_value > 1",
  };
  const assetRule = {
    propertyBinding: [{ extractor: "METADATA", view: "CogniteAsset", property: "status" }],
    expression: "status == 1",
  };
  const datapointOnly = {
    propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
  };

  it("shouldShowRuleForInspectorContext filters by instance type", () => {
    expect(shouldShowRuleForInspectorContext(tsRule as never, undefined)).toBe(true);
    expect(shouldShowRuleForInspectorContext(tsRule as never, "Time Series")).toBe(true);
    expect(shouldShowRuleForInspectorContext(assetRule as never, "Time Series")).toBe(false);
    expect(shouldShowRuleForInspectorContext(assetRule as never, "Asset")).toBe(true);
    expect(shouldShowRuleForInspectorContext(datapointOnly as never, "Asset")).toBe(false);
    expect(shouldShowRuleForInspectorContext(assetRule as never, "File")).toBe(true);
  });

  it("classifies TS-oriented and pure datapoint rules", () => {
    expect(isTimeSeriesOrientedRule(tsRule as never)).toBe(true);
    expect(isPureDatapointBindingRule(datapointOnly as never)).toBe(true);
    expect(isAssetContextRuleGroup({ id: "g", rules: [assetRule] } as never)).toBe(true);
    expect(isTsContextRuleGroup({ id: "g", rules: [tsRule] } as never)).toBe(true);
  });

  it("resolveAssetInspectorRuleGroupIds merges eval outputs", () => {
    const blueprint = {
      ruleGroups: [
        { id: "rg-asset", name: "Asset status", rules: [assetRule] },
        { id: "rg-ts", rules: [tsRule] },
      ],
    } as unknown as BlueprintDefinition;
    expect(
      resolveAssetInspectorRuleGroupIds(
        blueprint,
        ["rg-asset"],
        [
          { id: "rg-asset", fill: "#22c55e" },
          { id: "rg-ts", fill: "#ef4444" },
        ]
      )
    ).toEqual(["rg-asset"]);
  });

  it("ruleFillSeverityRank ranks a red breach over green", () => {
    expect(ruleFillSeverityRank("#ef4444")).toBeGreaterThan(ruleFillSeverityRank("#22c55e"));
  });

  it("parseRangeExpressionBoundaries rejects invalid bounds", () => {
    expect(parseRangeExpressionBoundaries("latest_value < 120 || latest_value > 50")).toBeNull();
    expect(parseRangeExpressionBoundaries("latest_value >= NaN && latest_value <= 10")).toBeNull();
  });

  it("selectTsFiredRuleOutputsForDisplay respects severity and skips disabled groups", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-1",
          enabled: true,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 2,
              expression: "latest_value > 20",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
              output: { fill: "#ef4444" },
            },
            {
              type: "single",
              priority: 1,
              expression: "latest_value > 10",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
              output: { fill: "#22c55e" },
            },
          ],
        },
        {
          id: "rg-off",
          enabled: false,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value > 5",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      // Toggles never change assignments: the off group stays assigned and is skipped as off.
      shapeRuleGroups: { "shape-1": ["rg-1", "rg-off"] },
    } as unknown as BlueprintDefinition;
    const outputs = selectTsFiredRuleOutputsForDisplay(blueprint, "shape-1", "ts-1", [
      { id: "rg-1", expression: "latest_value > 10", fill: "#22c55e" },
      { id: "rg-1", expression: "latest_value > 20", fill: "#ef4444" },
      { id: "rg-off", expression: "latest_value > 5", fill: "#f00" },
    ]);
    expect(outputs.map((o) => o.expression)).toEqual(["latest_value > 20", "latest_value > 10"]);
    expect(outputs).toHaveLength(2);
  });

  it("only includes thresholds from toggled-on assigned groups", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-on",
          enabled: true,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value > 42",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-off",
          enabled: false,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value > 1",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-on", "rg-off"] },
    } as unknown as BlueprintDefinition;
    const lines = extractSparklineThresholds(blueprint, "shape-1", undefined, "ts-1");
    expect(lines).toHaveLength(1);
    expect(lines[0]?.value).toBe(42);
  });

  it("selectAssetFiredRuleOutputsForDisplay keeps disabled groups with active fill", () => {
    const shapeId = "asset-shape";
    const blueprint = {
      ruleGroups: [{ id: "rg-1", enabled: false, rules: [assetRule] }],
      shapeRuleGroups: { [shapeId]: ["rg-1"] },
    } as unknown as BlueprintDefinition;
    expect(
      selectAssetFiredRuleOutputsForDisplay(blueprint, shapeId, [
        { id: "rg-1", fill: "#ef4444", expression: "status == 1" },
      ])
    ).toHaveLength(1);
  });
});

describe("resolveTsDisplayRuleGroupIds and TS inspector filters", () => {
  const tsRule = {
    propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
    expression: "latest_value > 1",
  };

  const blueprint = {
    ruleGroups: [
      { id: "rg-tag", tags: ["ts-1"], rules: [tsRule] },
      { id: "rg-persist", rules: [tsRule] },
      {
        id: "rg-asset-named",
        name: "Asset priority",
        rules: [
          {
            propertyBinding: [{ extractor: "METADATA", view: "CogniteAsset", property: "status" }],
          },
        ],
      },
    ],
    shapeRuleGroups: { "shape-1": ["rg-persist"] },
  } as unknown as BlueprintDefinition;

  it("resolveTsDisplayRuleGroupIds is the shape's (derived) entry plus groups that fired", () => {
    // The stored entry is already the scope's answer: the series id does not filter it again.
    expect(resolveTsDisplayRuleGroupIds(blueprint, "shape-1", "ts-1")).toEqual(["rg-persist"]);
    expect(resolveTsDisplayRuleGroupIds(blueprint, "shape-1", null)).toEqual(["rg-persist"]);
    expect(
      resolveTsDisplayRuleGroupIds(blueprint, "shape-1", "ts-1", [
        { id: "rg-tag", expression: "latest_value > 1", fill: "#22c55e" },
      ])
    ).toEqual(["rg-persist", "rg-tag"]);
  });

  it("filterTsInspectorRuleGroupIds keeps every candidate that is not a relation group", () => {
    expect(
      filterTsInspectorRuleGroupIds(blueprint, ["rg-tag", "rg-asset-named", "rg-persist"], "ts-1", [
        { id: "rg-persist", fill: "#22c55e" },
      ])
    ).toEqual(["rg-tag", "rg-asset-named", "rg-persist"]);
    expect(filterTsInspectorRuleGroupIds(blueprint, ["rg-persist"], "other-ts", undefined)).toEqual(
      ["rg-persist"]
    );
  });

  it("isComplementaryTsThresholdPair detects range and red/green numeric pairs", () => {
    expect(
      isComplementaryTsThresholdPair({
        rules: [
          { expression: "latest_value < 10 || latest_value > 90", output: { fill: "#ef4444" } },
          { expression: "latest_value >= 10 && latest_value <= 90", output: { fill: "#22c55e" } },
        ],
      })
    ).toBe(true);
    expect(
      isComplementaryTsThresholdPair({
        rules: [
          { expression: "latest_value > 10", output: { fill: "#ef4444" } },
          { expression: "latest_value <= 10", output: { fill: "#22c55e" } },
        ],
      })
    ).toBe(true);
    expect(
      isComplementaryTsThresholdPair({
        rules: [{ expression: "latest_value > 10", output: { fill: "#ef4444" } }],
      })
    ).toBe(false);
  });

  it("extractSparklineBand reads in-range boundaries from assigned groups", () => {
    const bp = {
      ruleGroups: [
        {
          id: "rg-range",
          enabled: true,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value >= 20 && latest_value <= 80",
              propertyBinding: [{ extractor: "CURRENT_VALUE" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-range"] },
    } as unknown as BlueprintDefinition;
    expect(extractSparklineBand(bp, "shape-1", "ts-1")).toEqual({
      lo: 20,
      hi: 80,
      fill: expect.any(String),
    });
  });

  it("selectTsFiredRuleOutputsForDisplay skips disabled groups and duplicate keys", () => {
    const bp = {
      ruleGroups: [
        {
          id: "rg-off",
          enabled: false,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              expression: "latest_value > 1",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
        {
          id: "rg-on",
          enabled: true,
          tags: ["ts-1"],
          rules: [
            {
              type: "single",
              priority: 1,
              expression: "latest_value > 10",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-off", "rg-on"] },
    } as unknown as BlueprintDefinition;
    expect(
      selectTsFiredRuleOutputsForDisplay(bp, "shape-1", "ts-1", [
        { id: "rg-off", expression: "latest_value > 1", fill: "#f00" },
        { id: "rg-on", expression: "latest_value > 10", fill: "#22c55e" },
        { id: "rg-on", expression: "latest_value > 10", fill: "#22c55e" },
      ])
    ).toEqual([{ id: "rg-on", expression: "latest_value > 10", fill: "#22c55e" }]);
  });

  it("filterAssetInspectorRuleGroupIds requires firing eval without error", () => {
    const assetRule = {
      propertyBinding: [{ extractor: "METADATA", view: "CogniteAsset", property: "status" }],
    };
    const blueprint = {
      ruleGroups: [{ id: "rg-asset", name: "Asset", rules: [assetRule] }],
    } as unknown as BlueprintDefinition;
    expect(
      filterAssetInspectorRuleGroupIds(
        blueprint,
        ["rg-asset"],
        [
          { id: "rg-asset", fill: "#22c55e" },
          { id: "rg-asset", error: "fail" },
        ]
      )
    ).toEqual(["rg-asset"]);
    expect(filterAssetInspectorRuleGroupIds(blueprint, ["rg-asset"], [])).toEqual([]);
  });

  it("isRelationStyleRuleGroup detects aggregation suffix expressions", () => {
    expect(
      isRelationStyleRuleGroup({
        id: "g1",
        rules: [{ expression: "activities_any == true" }],
      } as never)
    ).toBe(true);
    expect(ruleFillSeverityRank("#0000ff")).toBe(1);
    expect(normalizeTsCanvasFill("not-rgba")).toBe("not-rgba");
  });
});
