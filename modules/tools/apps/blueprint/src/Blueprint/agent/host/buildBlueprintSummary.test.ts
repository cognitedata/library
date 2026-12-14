import { blueprintAgentResourceUri } from "@/Blueprint/agent/host/blueprintHostConstants";
import { buildBlueprintAgentResources } from "@/Blueprint/agent/host/buildBlueprintAgentResources";
import {
  type BlueprintSummaryInput,
  MAX_SUMMARIZED_SELECTED_SHAPES,
  buildBlueprintSummary,
} from "@/Blueprint/agent/host/buildBlueprintSummary";
import {
  makeAppSettings,
  makeBlueprintDefinition,
  makeCanvasShape,
  makeRuleGroup,
  makeRuleOutput,
} from "@/test-utils/factories";
import { describe, expect, it, vi } from "vitest";

const blueprint = makeBlueprintDefinition({
  name: "Plant A",
  ornateShapes: [
    makeCanvasShape({ attrs: { id: "sheet", type: "FILE_URL", fileName: "PID-100.pdf" } }),
    makeCanvasShape({
      attrs: { id: "pump", coreAssetExternalId: "asset-1", coreAssetName: "Pump P-101" },
    }),
    makeCanvasShape({
      attrs: { id: "gauge", coreTimeseriesExternalId: "ts-1", coreTimeseriesName: "PT-101" },
    }),
  ],
  ruleGroups: [makeRuleGroup({ id: "g1", name: "Pressure" })],
  shapeRuleGroups: { pump: ["g1"] },
});

function input(overrides: Partial<BlueprintSummaryInput> = {}): BlueprintSummaryInput {
  return {
    blueprintExternalId: "bp-1",
    blueprint,
    evaluation: [
      {
        shapeKey: "pump",
        output: [makeRuleOutput({ id: "g1", fill: "#ef4444", expression: "pressure > 10" })],
        errors: [],
      },
    ],
    appDmConfig: makeAppSettings(),
    viewer: null,
    selectedShapeIds: [],
    ...overrides,
  };
}

describe("buildBlueprintSummary", () => {
  it("summarizes the open blueprint for the agent", () => {
    const summary = buildBlueprintSummary(input());

    expect(summary).toMatchObject({
      blueprintExternalId: "bp-1",
      blueprintName: "Plant A",
      sheetCount: 1,
      linkedAssetsCount: 1,
      linkedTimeseriesCount: 1,
      ruleStructure: { ruleGroups: [expect.objectContaining({ name: "Pressure" })] },
      selection: { count: 0, shapes: [] },
    });
  });

  it("keeps evaluation counts but drops per-shape id lists", () => {
    const summary = buildBlueprintSummary(input());

    expect("ruleEvaluationSummary" in summary && summary.ruleEvaluationSummary).toEqual({
      byFill: { "#ef4444": expect.objectContaining({ count: 1, alerting: true }) },
      byRuleGroup: { Pressure: { alerting: 1, other: 0, total: 1 } },
      unevaluatedShapeCount: 2,
    });
    expect(JSON.stringify(summary)).not.toContain("shapeIds");
  });

  it("passes the no-evaluation note through", () => {
    const summary = buildBlueprintSummary(input({ evaluation: undefined }));

    expect("ruleEvaluationSummary" in summary && summary.ruleEvaluationSummary).toEqual({
      byFill: [],
      note: "No evaluation data yet.",
    });
  });

  it("describes selected shapes by name and linked id", () => {
    const summary = buildBlueprintSummary(input({ selectedShapeIds: ["pump", "", "gauge"] }));

    expect("selection" in summary && summary.selection).toEqual({
      count: 2,
      shapes: [
        { name: "Pump P-101", kind: "asset", externalId: "asset-1" },
        { name: "PT-101", kind: "timeseries", externalId: "ts-1" },
      ],
    });
  });

  it("caps the listed selection but reports the full count", () => {
    const ids = Array.from({ length: MAX_SUMMARIZED_SELECTED_SHAPES + 10 }, () => "pump");
    const summary = buildBlueprintSummary(input({ selectedShapeIds: ids }));

    expect("selection" in summary && summary.selection.count).toBe(ids.length);
    expect("selection" in summary && summary.selection.shapes).toHaveLength(
      MAX_SUMMARIZED_SELECTED_SHAPES
    );
  });

  it("says so when no blueprint is loaded", () => {
    expect(buildBlueprintSummary(input({ blueprint: undefined }))).toEqual({
      error: "No blueprint is loaded yet.",
    });
  });
});

describe("buildBlueprintAgentResources", () => {
  it("exposes one blueprint summary resource that reads the latest state", async () => {
    const getSummaryInput = vi.fn(() => input());
    const [resource, ...rest] = buildBlueprintAgentResources({ getSummaryInput });

    expect(rest).toEqual([]);
    expect(resource.uri).toBe(blueprintAgentResourceUri());
    expect(`${resource.name} ${resource.description}`).not.toMatch(/canvas/i);
    expect(getSummaryInput).not.toHaveBeenCalled();

    await expect(resource.read()).resolves.toEqual([
      { type: "json", data: buildBlueprintSummary(input()) },
    ]);
    await resource.read();
    expect(getSummaryInput).toHaveBeenCalledTimes(2);
  });
});
