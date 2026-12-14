import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { afterEach, describe, expect, it } from "vitest";
import { handleGetBlueprintReportData } from "./blueprintToolHandlers";
import {
  type AssetAlertingShapeRow,
  REPORT_ALERTING_SHAPES_CAP,
  capReportAlertingShapeBuckets,
  convertToAlertingRules,
} from "./reportAlertingShapes";

// Ornate drags in Konva canvas dependencies; a simple recursive flattener runs cleanly in happy-dom.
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

// Static helper makes live DMS queries; stubbed to return mock relation instances deterministically.
vi.mock("@/Blueprint/utils/relation-query", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/utils/relation-query")>();
  return {
    ...actual,
    queryReverseRelationsBatch: vi.fn(
      async (_client: unknown, assetRefs: Array<{ space: string; externalId: string }>) => {
        const m = new Map<string, { instances: Array<{ properties: Record<string, unknown> }> }>();
        for (const ref of assetRefs) {
          m.set(`${ref.space}/${ref.externalId}`, {
            instances: [{ properties: {} }, { properties: {} }],
          });
        }
        return m;
      }
    ),
  };
});

function assetShape(id: string, name: string) {
  return {
    attrs: {
      id,
      coreAssetExternalId: `ext-${id}`,
      coreAssetName: name,
      x: 0,
      y: 0,
    },
  };
}

function timeseriesShape(id: string, name: string) {
  return {
    attrs: {
      id,
      coreTimeseriesExternalId: `ts-${id}`,
      coreTimeseriesName: name,
      x: 0,
      y: 0,
    },
  };
}

function makeBlueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return {
    name: "Test BP",
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes: [assetShape("s1", "E-1")] as unknown as BlueprintDefinition["ornateShapes"],
    ...overrides,
  } as BlueprintDefinition;
}

type EvalRow = {
  shapeKey: string;
  output: RuleOutput[];
  errors: string[];
};

type ReportPayload = {
  blueprintOverview?: { stats?: { relationRuleGroupCount?: number } };
  alertingRules: Array<{
    ruleGroupName?: string;
    ruleName?: string;
    assets: string[];
    timeseries: string[];
    isRelationGroup?: boolean;
    relationCount?: number;
  }>;
  alertingRelationRuleCount?: number;
  alertingRelationRuleGroupCount?: number;
  alertingTotalUniqueAssetsWithRelationAlerts?: number;
  disabledRelationGroupsSkipped?: Array<{ name: string; reason: string }>;
  alertingRulesTruncated?: boolean;
  alertingTotalUniqueAssets?: number;
  alertingTotalUniqueTimeseries?: number;
  notes?: { noAlertingShapes?: boolean };
};

describe("handleGetBlueprintReportData", () => {
  afterEach(() => {
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("returns rule-centric alertingRules for enabled canvas evaluation", async () => {
    const enabled: RuleGroup = {
      id: "g-on",
      name: "Risk On",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [
          {
            id: "g-on",
            fill: "#ff0000",
            expression: "true",
          },
        ],
        errors: [],
      },
    ];

    const blueprint = makeBlueprint({
      ruleGroups: [enabled],
      shapeRuleGroups: { s1: ["g-on"] },
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload).not.toHaveProperty("assetAlertingShapes");
    expect(payload).not.toHaveProperty("timeseriesAlertingShapes");
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "Risk On",
      ruleName: "High",
    });
    expect(payload.alertingRules[0].assets).toEqual(["E-1"]);
    expect(payload.alertingRules[0].timeseries).toEqual([]);
    expect(payload.alertingRules[0]).not.toHaveProperty("ruleType");
    expect(payload.alertingRules[0]).not.toHaveProperty("resourceType");
    expect(payload.alertingRules[0]).not.toHaveProperty("isRelationGroup");
    expect(payload.alertingRules[0]).not.toHaveProperty("relationCount");
  });

  it("surfaces isRelationGroup and relationCount for enabled relation rule groups", async () => {
    const enabled: RuleGroup = {
      id: "g-rel",
      name: "Work Orders",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [
          {
            id: "g-rel",
            fill: "#ff0000",
            expression: "workOrders_count > 0",
            relationCount: 3,
          },
        ],
        errors: [],
      },
    ];

    const blueprint = makeBlueprint({
      ruleGroups: [enabled],
      shapeRuleGroups: { s1: ["g-rel"] },
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "Work Orders",
      isRelationGroup: true,
      relationCount: 3,
    });
  });

  it("includes relation rules when eval strips fill (production path)", async () => {
    const enabled: RuleGroup = {
      id: "g-rel",
      name: "Work Orders",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [{ id: "g-rel", expression: "workOrders_count > 0", relationCount: 3 }],
        errors: [],
      },
    ];

    const result = await handleGetBlueprintReportData(
      makeBlueprint({ ruleGroups: [enabled], shapeRuleGroups: { s1: ["g-rel"] } }),
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "Work Orders",
      ruleName: "Overdue",
      fill: "#f00",
      isRelationGroup: true,
      relationCount: 3,
    });
  });

  it("includes badge-only relation segments without expression", async () => {
    const enabled: RuleGroup = {
      id: "g-rel",
      name: "Work Orders",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [{ id: "g-rel", relationCount: 4, metadata: { relationBadgeOverlay: "true" } }],
        errors: [],
      },
    ];

    const result = await handleGetBlueprintReportData(
      makeBlueprint({ ruleGroups: [enabled], shapeRuleGroups: { s1: ["g-rel"] } }),
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "Work Orders",
      isRelationGroup: true,
      relationCount: 4,
      fill: "#f00",
    });
  });

  it("on-demand evaluates disabled relation groups into alertingRules", async () => {
    const disabledRelation: RuleGroup = {
      id: "g-rel-off",
      name: "WO Alerts Off",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const blueprint = makeBlueprint({
      ruleGroups: [disabledRelation],
      shapeRuleGroups: { s1: ["g-rel-off"] },
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      [],
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "WO Alerts Off",
      ruleName: "Overdue",
      isRelationGroup: true,
      relationCount: 2,
      fill: "#f00",
      assets: ["E-1"],
    });
    expect(payload.blueprintOverview?.stats?.relationRuleGroupCount).toBe(1);
    expect(payload.alertingRelationRuleCount).toBe(1);
    expect(payload.alertingRelationRuleGroupCount).toBe(1);
    expect(payload.alertingTotalUniqueAssetsWithRelationAlerts).toBe(1);
    expect(payload.disabledRelationGroupsSkipped).toBeUndefined();
  });

  it("on-demand evaluates disabled relation groups when child rules are individually disabled", async () => {
    const disabledRelation: RuleGroup = {
      id: "g-rel-off",
      name: "WO Alerts Off",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          enabled: false,
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const result = await handleGetBlueprintReportData(
      makeBlueprint({
        ruleGroups: [disabledRelation],
        shapeRuleGroups: { s1: ["g-rel-off"] },
      }),
      [],
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "WO Alerts Off",
      isRelationGroup: true,
      relationCount: 2,
    });
  });

  it("uses the waiting rule-graph snapshot enabled state so UI-enabled relation groups are not skipped", async () => {
    const staleRecoilGroup: RuleGroup = {
      id: "g-rel",
      name: "WO Alerts",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const blueprint = makeBlueprint({
      ruleGroups: [staleRecoilGroup],
      shapeRuleGroups: { s1: ["g-rel"] },
    });
    pendingRuleGraphSnapshotRef.current = {
      ...blueprint,
      ruleGroups: [{ ...staleRecoilGroup, enabled: true }],
    };

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [
          {
            id: "g-rel",
            fill: "#ff0000",
            expression: "workOrders_count > 0",
            relationCount: 2,
          },
        ],
        errors: [],
      },
    ];

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.disabledRelationGroupsSkipped).toBeUndefined();
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0]).toMatchObject({
      ruleGroupName: "WO Alerts",
      isRelationGroup: true,
      relationCount: 2,
    });
  });

  it("does not list relation groups in disabledRelationGroupsSkipped when evaluation already has fired segments", async () => {
    const staleRecoilGroup: RuleGroup = {
      id: "g-rel",
      name: "WO Alerts",
      enabled: false,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;

    const blueprint = makeBlueprint({
      ruleGroups: [staleRecoilGroup],
      shapeRuleGroups: { s1: ["g-rel"] },
    });

    const evaluation: EvalRow[] = [
      {
        shapeKey: "s1",
        output: [
          {
            id: "g-rel",
            fill: "#ff0000",
            expression: "workOrders_count > 0",
            relationCount: 2,
          },
        ],
        errors: [],
      },
    ];

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      { ts: new Map(), assets: new Map([["ext-s1", "E-1"]]) },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.disabledRelationGroupsSkipped).toBeUndefined();
    expect(payload.alertingRules).toHaveLength(1);
  });

  it("routes TS-linked shape with asset link into alertingRules.timeseries", async () => {
    const enabled: RuleGroup = {
      id: "g-ts",
      name: "TS Limits",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "ts1",
        output: [{ id: "g-ts", fill: "#ff0000", expression: "true" }],
        errors: [],
      },
    ];

    const blueprint = makeBlueprint({
      ruleGroups: [enabled],
      shapeRuleGroups: { ts1: ["g-ts"] },
      ornateShapes: [
        {
          attrs: {
            id: "ts1",
            coreAssetExternalId: "asset-1",
            coreAssetName: "E-101",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesName: "PT-101.OP",
            x: 0,
            y: 0,
          },
        },
      ] as unknown as BlueprintDefinition["ornateShapes"],
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      {
        ts: new Map([["ts-1", "PT-101.OP"]]),
        assets: new Map([["asset-1", "E-101"]]),
      },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules).toHaveLength(1);
    expect(payload.alertingRules[0].assets).toEqual([]);
    expect(payload.alertingRules[0].timeseries).toEqual(["PT-101.OP"]);
  });

  it("routes canvas time-series-only shapes into alertingRules.timeseries", async () => {
    const enabled: RuleGroup = {
      id: "g-ts",
      name: "TS Limits",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = [
      {
        shapeKey: "ts1",
        output: [{ id: "g-ts", fill: "#ff0000", expression: "true" }],
        errors: [],
      },
    ];

    const blueprint = makeBlueprint({
      ruleGroups: [enabled],
      shapeRuleGroups: { ts1: ["g-ts"] },
      ornateShapes: [
        timeseriesShape("ts1", "PT-101.OP"),
      ] as unknown as BlueprintDefinition["ornateShapes"],
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      { ts: new Map([["ts-ts1", "PT-101.OP"]]), assets: new Map() },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRules[0]?.timeseries).toEqual(["PT-101.OP"]);
    expect(payload.alertingRules[0]?.assets).toEqual([]);
  });

  it("exposes truncation metadata when asset rows exceed cap before rule aggregation", async () => {
    const enabled: RuleGroup = {
      id: "g-on",
      name: "Risk On",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;

    const evaluation: EvalRow[] = Array.from(
      { length: REPORT_ALERTING_SHAPES_CAP + 5 },
      (_, i) => ({
        shapeKey: `s${i}`,
        output: [{ id: "g-on", fill: "#ff0000", expression: "true" }],
        errors: [],
      })
    );

    const shapeRuleGroups: Record<string, string[]> = {};
    const ornateShapes = evaluation.map((_, i) => assetShape(`s${i}`, `E-${i}`));
    for (const row of evaluation) {
      shapeRuleGroups[row.shapeKey] = ["g-on"];
    }

    const blueprint = makeBlueprint({
      ruleGroups: [enabled],
      shapeRuleGroups,
      ornateShapes: ornateShapes as unknown as BlueprintDefinition["ornateShapes"],
    });

    const result = await handleGetBlueprintReportData(
      blueprint,
      evaluation,
      {} as never,
      undefined,
      {
        ts: new Map(),
        assets: new Map(evaluation.map((_, i) => [`ext-s${i}`, `E-${i}`])),
      },
      undefined
    );

    const payload = JSON.parse(result.text ?? "{}") as ReportPayload;
    expect(payload.alertingRulesTruncated).toBe(true);
    expect(payload.alertingTotalUniqueAssets).toBe(REPORT_ALERTING_SHAPES_CAP);
    expect(payload.alertingRules[0]?.assets).toHaveLength(REPORT_ALERTING_SHAPES_CAP);
  });

  it("sort + cap keeps high-severity asset row when total exceeds REPORT_ALERTING_SHAPES_CAP", () => {
    const informational: AssetAlertingShapeRow[] = Array.from(
      { length: REPORT_ALERTING_SHAPES_CAP },
      (_, i) => ({
        asset: `info-${i}`,
        segments: [{ fill: "#00ff00", ruleName: "ok" }],
      })
    );
    informational.push({
      asset: "E-critical-disabled",
      segments: [{ fill: "#ff0000", ruleName: "RC2", ruleGroupName: "G1" }],
    });

    const capped = capReportAlertingShapeBuckets({
      assetAlertingShapes: informational,
      timeseriesAlertingShapes: [],
    });

    expect(capped.assetMeta.truncated).toBe(true);
    expect(capped.assetMeta.totalCount).toBe(REPORT_ALERTING_SHAPES_CAP + 1);
    expect(capped.assetAlertingShapes.some((r) => r.asset === "E-critical-disabled")).toBe(true);
  });

  it("rule-centric payload is much smaller than asset-centric for many assets sharing rules", () => {
    const assetRows: AssetAlertingShapeRow[] = Array.from({ length: 500 }, (_, i) => ({
      asset: `Asset-${i}`,
      segments: [
        {
          ruleGroupName: "Safety Risk Current",
          ruleName: "Gov Safety Risk RC2",
          expression: "risk == 2",
          fill: "#ff0000",
        },
      ],
    }));
    const capped = capReportAlertingShapeBuckets({
      assetAlertingShapes: assetRows,
      timeseriesAlertingShapes: [],
    });
    const assetCentric = JSON.stringify({
      assetAlertingShapes: capped.assetAlertingShapes,
      timeseriesAlertingShapes: capped.timeseriesAlertingShapes,
    });
    const ruleCentric = JSON.stringify({
      alertingRules: convertToAlertingRules(
        capped.assetAlertingShapes,
        capped.timeseriesAlertingShapes
      ),
    });
    expect(ruleCentric.length).toBeLessThan(assetCentric.length / 10);
    expect(JSON.parse(ruleCentric).alertingRules).toHaveLength(1);
  });
});

describe("convertToAlertingRules", () => {
  it("merges multiple assets under one rule variant", () => {
    const rules = convertToAlertingRules(
      [
        {
          asset: "E-1",
          segments: [
            {
              ruleGroupName: "G1",
              ruleName: "R1",
              expression: "x > 1",
              fill: "#f00",
            },
          ],
        },
        {
          asset: "E-2",
          segments: [
            {
              ruleGroupName: "G1",
              ruleName: "R1",
              expression: "x > 1",
              fill: "#f00",
            },
          ],
        },
      ],
      []
    );
    expect(rules).toHaveLength(1);
    expect(rules[0].assets).toEqual(["E-1", "E-2"]);
  });
});
