import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  getEffectiveEnabledRuleGroupIds,
  mergeEvalOutputsPreservingRelationFields,
  mergeEvalRowsForSidebarPublish,
  mergeEvalRowsFromBatchOutput,
  mergeRelationOutputsIntoEvalRow,
  shouldEmitBadgeOutputsUpdate,
} from "./relation-eval-atom-merge";

const blueprintWithGroups = (
  groups: Array<{ id: string; enabled?: boolean }>
): BlueprintDefinition =>
  ({
    ruleGroups: groups.map((g) => ({
      id: g.id,
      name: g.id,
      enabled: g.enabled,
      rules: [],
    })),
    ruleBundles: [],
  }) as unknown as BlueprintDefinition;

describe("shouldEmitBadgeOutputsUpdate", () => {
  it("emits once for identical outputs and again when outputs change", () => {
    const lastWritten = new Map<string, string>();
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f00", relationCount: 2, expression: "workOrders_count > 0" },
    ];

    expect(shouldEmitBadgeOutputsUpdate(lastWritten, "shape-1", outputs)).toBe(true);
    expect(shouldEmitBadgeOutputsUpdate(lastWritten, "shape-1", outputs)).toBe(false);

    const updated: RuleOutput[] = [
      { id: "g1", fill: "#f00", relationCount: 3, expression: "workOrders_count > 0" },
    ];
    expect(shouldEmitBadgeOutputsUpdate(lastWritten, "shape-1", updated)).toBe(true);
  });
});

describe("mergeRelationOutputsIntoEvalRow", () => {
  it("keeps scalar outputs and replaces relation segments", () => {
    const existing = {
      shapeKey: "shape-1",
      errors: [] as string[],
      output: [
        { id: "scalar-g", fill: "#0f0", expression: "pressure > 10" },
        { id: "rel-g", relationCount: 1, fill: "#f00" },
        { id: "rel-err", relationError: { message: "x", view: "v", linkProperty: "asset" } },
      ],
    };

    const relationOutputs: RuleOutput[] = [
      { id: "rel-g", fill: "#f00", relationCount: 4, expression: "workOrders_count > 0" },
    ];

    const merged = mergeRelationOutputsIntoEvalRow(existing, relationOutputs);
    expect(merged.output).toEqual([
      { id: "scalar-g", fill: "#0f0", expression: "pressure > 10" },
      { id: "rel-g", fill: "#f00", relationCount: 4, expression: "workOrders_count > 0" },
    ]);
  });
});

describe("mergeEvalOutputsPreservingRelationFields", () => {
  it("preserves relationCount and fill when eval replaces the row", () => {
    const existing = {
      shapeKey: "shape-1",
      errors: [] as string[],
      output: [
        { id: "rel-g", relationCount: 5, fill: "#f00", metadata: { relationBadgeOverlay: "true" } },
      ],
    };
    const evalOutput: RuleOutput[] = [
      { id: "rel-g", expression: "workOrders_count > 0", metadata: {} },
    ];

    const merged = mergeEvalOutputsPreservingRelationFields(existing, evalOutput);
    expect(merged).toEqual([
      {
        id: "rel-g",
        expression: "workOrders_count > 0",
        metadata: {},
        relationCount: 5,
        fill: "#f00",
      },
    ]);
  });

  it("keeps badge-only relation segments not present in eval output", () => {
    const existing = {
      shapeKey: "shape-1",
      errors: [] as string[],
      output: [{ id: "rel-g", relationCount: 2, metadata: { relationBadgeOverlay: "true" } }],
    };
    const evalOutput: RuleOutput[] = [{ id: "scalar-g", fill: "#0f0", expression: "true" }];

    const merged = mergeEvalOutputsPreservingRelationFields(existing, evalOutput);
    expect(merged).toEqual([
      { id: "scalar-g", fill: "#0f0", expression: "true" },
      { id: "rel-g", relationCount: 2, metadata: { relationBadgeOverlay: "true" } },
    ]);
  });

  it("drops badge-only relation segments for disabled groups", () => {
    const existing = {
      shapeKey: "shape-1",
      errors: [] as string[],
      output: [
        { id: "disabled-rel", relationCount: 2, fill: "#f00", expression: "workOrders_count > 0" },
        { id: "enabled-rel", relationCount: 1, fill: "#0f0", expression: "tasks_count > 0" },
      ],
    };
    const evalOutput: RuleOutput[] = [{ id: "scalar-g", fill: "#0f0", expression: "true" }];
    const enabledGroupIds = new Set(["enabled-rel", "scalar-g"]);

    const merged = mergeEvalOutputsPreservingRelationFields(existing, evalOutput, enabledGroupIds);
    expect(merged).toEqual([
      { id: "scalar-g", fill: "#0f0", expression: "true" },
      { id: "enabled-rel", relationCount: 1, fill: "#0f0", expression: "tasks_count > 0" },
    ]);
  });
});

describe("mergeEvalRowsForSidebarPublish", () => {
  it("preserves relation fill when eval publish would have wiped overlay data", () => {
    const prev = [
      {
        shapeKey: "s1",
        errors: [] as string[],
        output: [
          {
            id: "rel-g",
            fill: "#ff0000",
            relationCount: 2,
            expression: "workOrders_count > 0",
          },
        ],
      },
    ];
    const evalRows = [
      {
        shapeKey: "s1",
        errors: [] as string[],
        output: [{ id: "rel-g", expression: "workOrders_count > 0", relationCount: 2 }],
      },
    ];

    const merged = mergeEvalRowsForSidebarPublish(
      prev,
      evalRows,
      blueprintWithGroups([{ id: "rel-g" }])
    );
    expect(merged[0]?.output[0]).toMatchObject({
      id: "rel-g",
      expression: "workOrders_count > 0",
      relationCount: 2,
      fill: "#ff0000",
    });
  });

  it("prunes disabled group segments from rows not in the eval batch", () => {
    const prev = [
      {
        shapeKey: "s1",
        errors: [] as string[],
        output: [
          {
            id: "disabled-g",
            fill: "#ff0000",
            relationCount: 2,
            expression: "workOrders_count > 0",
          },
        ],
      },
    ];
    const evalRows = [
      {
        shapeKey: "s2",
        errors: [] as string[],
        output: [{ id: "enabled-g", fill: "#00ff00", expression: "pressure > 10" }],
      },
    ];
    const blueprint = blueprintWithGroups([
      { id: "disabled-g", enabled: false },
      { id: "enabled-g", enabled: true },
    ]);

    const merged = mergeEvalRowsForSidebarPublish(prev, evalRows, blueprint);
    expect(merged.find((r) => r.shapeKey === "s1")?.output).toEqual([]);
    expect(merged.find((r) => r.shapeKey === "s2")?.output).toEqual([
      { id: "enabled-g", fill: "#00ff00", expression: "pressure > 10" },
    ]);
  });
});

describe("mergeEvalRowsFromBatchOutput", () => {
  it("sweeps disabled groups from rows outside the partial eval batch", () => {
    const prev = [
      {
        shapeKey: "unchanged-shape",
        errors: [] as string[],
        output: [
          {
            id: "disabled-g",
            fill: "#ff0000",
            relationCount: 3,
            expression: "workOrders_count > 0",
          },
        ],
      },
      {
        shapeKey: "updated-shape",
        errors: [] as string[],
        output: [
          {
            id: "disabled-g",
            fill: "#ff0000",
            relationCount: 1,
            expression: "workOrders_count > 0",
          },
        ],
      },
    ];
    const blueprint = blueprintWithGroups([
      { id: "disabled-g", enabled: false },
      { id: "enabled-g", enabled: true },
    ]);
    const batchOutputs = {
      "updated-shape": [{ id: "enabled-g", fill: "#00ff00", expression: "pressure > 10" }],
    };

    const merged = mergeEvalRowsFromBatchOutput(prev, batchOutputs, blueprint);
    expect(merged.find((r) => r.shapeKey === "unchanged-shape")?.output).toEqual([]);
    expect(merged.find((r) => r.shapeKey === "updated-shape")?.output).toEqual([
      { id: "enabled-g", fill: "#00ff00", expression: "pressure > 10" },
    ]);
  });
});

describe("getEffectiveEnabledRuleGroupIds", () => {
  it("excludes disabled groups and groups in all-disabled bundles", () => {
    const blueprint = {
      ruleGroups: [
        { id: "g-on", enabled: true, rules: [] },
        { id: "g-off", enabled: false, rules: [] },
        { id: "g-bundle-off", enabled: true, rules: [] },
      ],
      ruleBundles: [{ id: "b1", enabled: false, ruleGroupIds: ["g-bundle-off"] }],
    } as unknown as BlueprintDefinition;

    expect(getEffectiveEnabledRuleGroupIds(blueprint)).toEqual(new Set(["g-on"]));
  });
});
