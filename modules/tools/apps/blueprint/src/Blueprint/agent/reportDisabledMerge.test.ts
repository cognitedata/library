import type { RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import type { DmsViewRef } from "./reportAlertingShapes";
import {
  mergeDisabledGroupEvalIntoAlertingShapes,
  resolveEffectiveRuleNameFromGroupRules,
} from "./reportDisabledMerge";

const TS_VIEW: DmsViewRef = {
  space: "cdf_cdm",
  externalId: "CogniteTimeSeries",
  version: "v1",
};

function disabledGroup(name: string): RuleGroup {
  return {
    id: `g-${name}`,
    name,
    enabled: false,
    rules: [
      {
        id: "r1",
        name: "RC1",
        expression: "x > 0",
        output: { fill: "#ff0000" },
        propertyBinding: [],
      },
    ],
  } as unknown as RuleGroup;
}

describe("mergeDisabledGroupEvalIntoAlertingShapes", () => {
  it("merges disabled group asset match into assetAlertingShapes", () => {
    const group = disabledGroup("Risk Level Off");
    const {
      assetAlertingShapes,
      timeseriesAlertingShapes,
      disabledGroupsEvaluated,
      disabledGroupsSkipped,
    } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [
              {
                name: "E-100",
                externalId: "e100",
                resourceType: "asset",
                matchedRule: "RC1",
                fill: "#ff0000",
              },
            ],
          },
        },
      ],
      TS_VIEW
    );

    expect(disabledGroupsEvaluated).toEqual(["Risk Level Off"]);
    expect(disabledGroupsSkipped).toEqual([]);
    expect(timeseriesAlertingShapes).toHaveLength(0);
    expect(assetAlertingShapes).toHaveLength(1);
    expect(assetAlertingShapes[0].asset).toBe("E-100");
    expect(assetAlertingShapes[0].segments[0]).toMatchObject({
      ruleGroupName: "Risk Level Off",
      ruleName: "RC1",
    });
  });

  it("merges disabled group timeseries match into timeseriesAlertingShapes", () => {
    const group = disabledGroup("TS Limits Off");
    const { assetAlertingShapes, timeseriesAlertingShapes } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [
          {
            group,
            ok: true,
            parsed: {
              matches: [
                {
                  name: "PT-101.OP",
                  externalId: "ts-101",
                  resourceType: "timeseries",
                  matchedRule: "RC1",
                  fill: "#ff0000",
                },
              ],
            },
          },
        ],
        TS_VIEW
      );

    expect(assetAlertingShapes).toHaveLength(0);
    expect(timeseriesAlertingShapes).toHaveLength(1);
    expect(timeseriesAlertingShapes[0].timeseries).toBe("PT-101.OP");
    expect(timeseriesAlertingShapes[0].segments[0]).not.toHaveProperty("resourceType");
    expect(timeseriesAlertingShapes[0].segments[0]).not.toHaveProperty("ruleType");
  });

  it("records skipped group when evaluation fails", () => {
    const group = disabledGroup("Broken Group");
    const { disabledGroupsEvaluated, disabledGroupsSkipped } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [
          {
            group,
            ok: false,
            text: "Blueprint is still initializing",
          },
        ],
        TS_VIEW
      );

    expect(disabledGroupsEvaluated).toEqual([]);
    expect(disabledGroupsSkipped).toEqual([
      { name: "Broken Group", reason: "Blueprint is still initializing" },
    ]);
  });

  it("merges bundle-suppressed group (bundle off, group enabled)", () => {
    const group: RuleGroup = {
      id: "g-sup",
      name: "Suppressed Group",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "RC1",
          expression: "true",
          output: { fill: "#ff0000" },
          propertyBinding: [],
        },
      ],
    } as unknown as RuleGroup;

    const { assetAlertingShapes, disabledGroupsEvaluated } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [
          {
            group,
            ok: true,
            parsed: {
              matches: [
                {
                  name: "E-200",
                  externalId: "e200",
                  resourceType: "asset",
                  matchedRule: "RC1",
                  fill: "#ff0000",
                },
              ],
            },
          },
        ],
        TS_VIEW
      );

    expect(disabledGroupsEvaluated).toContain("Suppressed Group");
    expect(assetAlertingShapes[0]?.segments[0]?.ruleGroupName).toBe("Suppressed Group");
  });

  it("routes disabled match to timeseries when group binds Time Series view", () => {
    const group: RuleGroup = {
      id: "g-ts-bind",
      name: "TS Limit Monitoring",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "RC1",
          expression: "true",
          output: { fill: "#ff0000" },
          propertyBinding: [
            {
              space: TS_VIEW.space,
              view: TS_VIEW.externalId,
              version: TS_VIEW.version,
              property: "value",
              extractor: "CURRENT_VALUE",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const { timeseriesAlertingShapes, assetAlertingShapes } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [
          {
            group,
            ok: true,
            parsed: {
              matches: [
                {
                  name: "E-500",
                  externalId: "e500",
                  resourceType: "asset",
                  matchedRule: "RC1",
                  fill: "#ff0000",
                },
              ],
            },
          },
        ],
        TS_VIEW
      );

    expect(assetAlertingShapes).toHaveLength(0);
    expect(timeseriesAlertingShapes[0]?.timeseries).toBe("E-500");
  });

  it("appends segment to existing asset row", () => {
    const group = disabledGroup("Extra Group");
    const assetAlertingShapes = [
      {
        asset: "E-100",
        segments: [{ ruleGroupName: "Enabled Group", evaluationSource: "canvas" }],
      },
    ];

    const { assetAlertingShapes: out } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes, timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [
              {
                name: "E-100",
                externalId: "e100",
                resourceType: "asset",
                matchedRule: "RC1",
                fill: "#ff0000",
              },
            ],
          },
        },
      ],
      TS_VIEW
    );

    expect(out).toHaveLength(1);
    expect(out[0].segments).toHaveLength(2);
  });

  it("infers effectiveRuleName from group.rules when matchedRule is null", () => {
    const group: RuleGroup = {
      id: "g-risk",
      name: "Risk Level",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "Gov Economic Risk RC1 @ Site",
          expression: "risk == 1",
          output: { fill: "#ff0000" },
          propertyBinding: [],
        },
        {
          id: "r2",
          name: "Gov Economic Risk RC2 @ Site",
          expression: "risk == 2",
          output: { fill: "#ffaa00" },
          propertyBinding: [],
        },
      ],
    } as unknown as RuleGroup;

    const { assetAlertingShapes } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [
              {
                name: "E-300",
                externalId: "e300",
                resourceType: "asset",
                matchedRule: null,
                fill: "#ff0000",
                resolvedValues: { risk: "1" },
              },
            ],
          },
        },
      ],
      TS_VIEW
    );

    expect(assetAlertingShapes).toHaveLength(1);
    expect(assetAlertingShapes[0]?.segments[0]).toMatchObject({
      ruleGroupName: "Risk Level",
      ruleName: "Gov Economic Risk RC1 @ Site",
      fill: "#ff0000",
    });
  });

  it("skips group when evaluation succeeds but parsed payload is missing", () => {
    const group = disabledGroup("No Payload");
    const { disabledGroupsSkipped } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [{ group, ok: true }],
      TS_VIEW
    );
    expect(disabledGroupsSkipped).toEqual([
      { name: "No Payload", reason: "invalid evaluation response" },
    ]);
  });

  it("skips matches that cannot resolve an effective rule name", () => {
    const group = disabledGroup("Unmatched");
    const { assetAlertingShapes, disabledGroupsEvaluated } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [
          {
            group,
            ok: true,
            parsed: {
              matches: [
                {
                  name: "E-400",
                  resourceType: "asset",
                  matchedRule: null,
                  resolvedValues: { unknown: "x" },
                },
              ],
            },
          },
        ],
        TS_VIEW
      );
    expect(disabledGroupsEvaluated).toEqual(["Unmatched"]);
    expect(assetAlertingShapes).toHaveLength(0);
  });

  it("includes relationCount on relation rule group segments", () => {
    const group: RuleGroup = {
      id: "g-rel",
      name: "Relation Off",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "RC1",
          expression: "true",
          output: { fill: "#ff0000" },
          propertyBinding: [
            {
              space: "sp",
              view: "WorkOrder",
              version: "v1",
              property: "workOrders",
              extractor: "CURRENT_VALUE",
              relationType: "reverse_direct",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const { assetAlertingShapes } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [
              {
                name: "E-500",
                resourceType: "asset",
                matchedRule: "RC1",
                relationCount: 3,
              },
            ],
          },
        },
      ],
      TS_VIEW
    );

    expect(assetAlertingShapes[0]?.segments[0]).toMatchObject({
      isRelationGroup: true,
      relationCount: 3,
    });
  });
});

describe("resolveEffectiveRuleNameFromGroupRules", () => {
  it("returns null when matchedRule and resolvedValues are empty", () => {
    const group = disabledGroup("G");
    expect(resolveEffectiveRuleNameFromGroupRules(group, { matchedRule: null })).toBeNull();
  });

  it("skips unnamed rules and resolves from rule.name when label matches", () => {
    const group: RuleGroup = {
      id: "g1",
      name: "Group",
      enabled: false,
      rules: [
        { id: "r0", name: "  ", expression: "true", output: {}, propertyBinding: [] },
        { id: "r1", name: "RC Label", expression: "true", output: {}, propertyBinding: [] },
      ],
    } as unknown as RuleGroup;

    expect(
      resolveEffectiveRuleNameFromGroupRules(group, {
        matchedRule: null,
        resolvedValues: { field: "RC Label" },
      })
    ).toBe("RC Label");
  });
});

describe("mergeDisabledGroupEvalIntoAlertingShapes edge cases", () => {
  it("uses default failure reason when evaluation text is missing", () => {
    const group = disabledGroup("Failed");
    const { disabledGroupsSkipped } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [{ group, ok: false }],
      TS_VIEW
    );
    expect(disabledGroupsSkipped[0]?.reason).toBe("evaluation failed");
  });

  it("handles successful eval with no matches array", () => {
    const group = disabledGroup("Empty Matches");
    const { assetAlertingShapes, disabledGroupsEvaluated } =
      mergeDisabledGroupEvalIntoAlertingShapes(
        { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
        [group],
        [{ group, ok: true, parsed: { ruleNames: [] } }],
        TS_VIEW
      );
    expect(disabledGroupsEvaluated).toEqual(["Empty Matches"]);
    expect(assetAlertingShapes).toHaveLength(0);
  });

  it("uses rule output fill and metadata when match omits fill", () => {
    const group: RuleGroup = {
      id: "g-meta",
      name: "Metadata Group",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "RC1",
          expression: "true",
          output: { fill: "#00ff00" },
          metadata: { severity: "high" },
          propertyBinding: [],
        },
      ],
    } as unknown as RuleGroup;

    const { assetAlertingShapes } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [{ name: "E-600", resourceType: "asset", matchedRule: "RC1" }],
          },
        },
      ],
      TS_VIEW
    );

    expect(assetAlertingShapes[0]?.segments[0]).toMatchObject({
      fill: "#00ff00",
      metadata: { severity: "high" },
    });
  });

  it("omits metadata when rule metadata is empty", () => {
    const group: RuleGroup = {
      id: "g-plain",
      name: "Plain Group",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "RC1",
          expression: "true",
          output: { fill: "#00ff00" },
          metadata: {},
          propertyBinding: [],
        },
      ],
    } as unknown as RuleGroup;

    const { assetAlertingShapes } = mergeDisabledGroupEvalIntoAlertingShapes(
      { assetAlertingShapes: [], timeseriesAlertingShapes: [] },
      [group],
      [
        {
          group,
          ok: true,
          parsed: {
            matches: [{ name: "E-700", resourceType: "asset", matchedRule: "RC1" }],
          },
        },
      ],
      TS_VIEW
    );

    expect(assetAlertingShapes[0]?.segments[0]?.metadata).toBeUndefined();
  });
});
