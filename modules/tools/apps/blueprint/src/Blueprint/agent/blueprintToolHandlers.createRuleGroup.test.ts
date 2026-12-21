import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/test-utils/genericDmFixtures";
import { describe, expect, it } from "vitest";
import type { BlueprintDefinition } from "../typings";
import { handleCreateRuleGroup, verbatimBindingCatalogLines } from "./blueprintToolHandlers";

const emptyBlueprint = (): BlueprintDefinition =>
  ({
    name: "Test BP",
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes: [],
  }) as unknown as BlueprintDefinition;

describe("handleCreateRuleGroup", () => {
  it("accepts relation rules and round-trips relationFilterCondition", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Overdue work orders",
        rules: [
          {
            expression: "workOrders_any == true",
            fill: "#ef4444",
            propertyBinding: { property: "workOrders", extractor: "METADATA" },
            relationView: TEST_WORK_ORDER_VIEW,
            relationLinkProperty: "asset",
            relationFilterCondition: 'status == "Overdue"',
          },
        ],
      },
      emptyBlueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { rows?: Array<Record<string, unknown>> } };
    expect(spec.preview?.rows?.[0]?.relationFilterCondition).toBe('status == "Overdue"');
  });

  it("rejects scalar rules missing required extractor", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Scalar rule",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              property: "criticalRisk",
              space: TEST_RELATION_SPACE,
              view: "PlantAsset",
              version: "v1",
            },
          },
        ],
      },
      emptyBlueprint()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toMatch(/extractor/);
  });

  it("resolves extending view from binding index and rejects unknown properties", () => {
    const ASSET = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
    const DEMO = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };
    const def = (ref: typeof ASSET, props: string[], chain: Array<typeof ASSET>) => ({
      ref,
      implementsChain: chain,
      kind: "asset" as const,
      properties: props.map((identifier) => ({ identifier, category: "text" as never })),
    });
    const index = {
      definitions: new Map([
        ["cdf_cdm:CogniteAsset/v1", def(ASSET, ["name"], [])],
        ["sp_blueprint_demo:BlueprintDemoAsset/v1", def(DEMO, ["corrosionRate"], [ASSET])],
      ]),
      implementers: new Map([["cdf_cdm:CogniteAsset/v1", [def(DEMO, ["corrosionRate"], [ASSET])]]]),
    };
    const rule = (property: string) => ({
      expression: `${property} >= 0.8`,
      fill: "#ef4444",
      propertyBinding: {
        space: ASSET.space,
        view: ASSET.externalId,
        version: ASSET.version,
        property,
        extractor: "NAME",
      },
    });

    const ok = handleCreateRuleGroup(
      { name: "Corrosion", rules: [rule("corrosionRate")] },
      emptyBlueprint(),
      index
    );
    expect(ok.ok).toBe(true);
    const bad = handleCreateRuleGroup(
      { name: "Nope", rules: [rule("wearIndex")] },
      emptyBlueprint(),
      index
    );
    expect(bad.ok).toBe(false);
    expect(bad.text).toContain("Wear Index isn't in CogniteAsset or the views that extend it");
  });

  it("verbatimBindingCatalogLines formats reverse_direct relation bindings", () => {
    const bp = {
      ...emptyBlueprint(),
      ruleGroups: [
        {
          id: "g1",
          name: "WO rule",
          rules: [
            {
              id: "r1",
              type: "single",
              expression: "workOrders_count > 0",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "PlantAsset",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
    } as unknown as BlueprintDefinition;
    expect(verbatimBindingCatalogLines(bp)[0]).toContain(
      `[relation: ${TEST_RELATION_SPACE}/WorkOrder/v1 via asset]`
    );
  });
});
