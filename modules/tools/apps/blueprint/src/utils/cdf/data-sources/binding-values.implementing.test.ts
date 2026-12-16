import type { PropertyBinding } from "@/Blueprint/typings";
import { buildRuleContext, ruleFires } from "@/Blueprint/utils/rule-context";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";

import { ruleFieldValuesByProperty } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { type LinkedShapeRef, fetchBindingValues } from "./binding-values";
import { bindingValueKey } from "./resolve-binding";
import { resetViewDefinitionCachesForTests } from "./view-definitions";

const ASSET = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };
const BASE2 = { space: "sp_y", externalId: "Base2", version: "v1" };
const UNRELATED = { space: "sp_x", externalId: "Unrelated", version: "v1" };

const prop = (container: string, name: string) => ({
  container: { space: "s", externalId: container },
  containerPropertyIdentifier: name,
  type: { type: "float64" },
});

const binding = (property: string): PropertyBinding => ({
  space: ASSET.space,
  view: ASSET.externalId,
  version: ASSET.version,
  property,
  extractor: "NAME",
});

/** atlas-demo: valhall-assets:WMT:23-TI-92537 holds riskCategory 3 and corrosionRate 5 in the demo view. */
function atlasDemoSdk() {
  const sdk = createMockCogniteClient();
  const defs = [
    { ...ASSET, implements: [], properties: { name: prop("a", "name") } },
    {
      ...DEMO,
      implements: [ASSET],
      properties: {
        name: prop("d", "name"),
        riskCategory: prop("d", "riskCategory"),
        corrosionRate: prop("d", "corrosionRate"),
      },
    },
    { ...BASE2, implements: [], properties: { name: prop("b", "name") } },
    { ...UNRELATED, implements: [], properties: { corrosionRate: prop("u", "corrosionRate") } },
  ];
  vi.mocked(sdk.views.retrieve).mockImplementation((async (
    refs: Array<{ space: string; externalId: string; version: string }>
  ) => ({
    items: defs.filter((d) =>
      refs.some(
        (r) => r.space === d.space && r.externalId === d.externalId && r.version === d.version
      )
    ),
  })) as never);
  vi.mocked(sdk.views.list).mockImplementation((async () => ({ items: defs })) as never);
  vi.mocked(sdk.instances.retrieve).mockImplementation((async (request: {
    sources?: Array<{ source: { externalId: string } }>;
    items: Array<{ space: string; externalId: string }>;
  }) => {
    const view = request.sources?.[0]?.source.externalId;
    return {
      items: request.items
        .filter(
          (i) =>
            i.space === "valhall-assets" &&
            i.externalId === "WMT:23-TI-92537" &&
            (view === "BlueprintDemoAsset" || view === "Unrelated")
        )
        .map((i) => ({
          instanceType: "node",
          ...i,
          properties:
            view === "Unrelated"
              ? { sp_x: { "Unrelated/v1": { corrosionRate: 999 } } }
              : {
                  sp_blueprint_demo: {
                    "BlueprintDemoAsset/v1": { riskCategory: 3, corrosionRate: 5 },
                  },
                },
        })),
    };
  }) as never);
  resetViewDefinitionCachesForTests(sdk);
  return sdk;
}

describe("fetchBindingValues: views that extend the bound view", () => {
  it("reads a property the bound view lacks from the implementing view (atlas-demo parity)", async () => {
    const sdk = atlasDemoSdk();
    const corrosion = binding("corrosionRate");
    const risk = binding("riskCategory");
    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([["box", [corrosion, risk]]]),
      linkedRefs: new Map<string, LinkedShapeRef>([
        ["box", { space: "valhall-assets", externalId: "WMT:23-TI-92537", resourceType: "asset" }],
      ]),
      timeSeriesView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
      bindingViewKinds: new Map([[`${ASSET.space}:${ASSET.externalId}/${ASSET.version}`, "asset"]]),
    });

    const values = result.valuesByShape.box;
    expect(values[bindingValueKey(corrosion)]).toBe(5);
    expect(values[bindingValueKey(risk)]).toBe(3);

    // The rule fires, built from its own bindings.
    const rule = {
      expression: "corrosionRate >= 0.8",
      type: "single" as const,
      propertyBinding: [corrosion],
    };
    const built = buildRuleContext(rule, values, ["corrosionRate"]);
    expect(built.missing).toEqual([]);
    expect(ruleFires(rule, built.context, ["corrosionRate"])).toBe(true);

    // The asset card's rule field shows the same value.
    expect(ruleFieldValuesByProperty(values)).toMatchObject({ corrosionRate: 5, riskCategory: 3 });
  });

  it("never reads a view that does not implement the bound view", async () => {
    const sdk = atlasDemoSdk();
    // Only the unrelated view defines `corrosionRate`, and it does not extend Base2.
    const onBase2 = { ...binding("corrosionRate"), space: BASE2.space, view: BASE2.externalId };
    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([["box", [onBase2]]]),
      linkedRefs: new Map<string, LinkedShapeRef>([
        ["box", { space: "valhall-assets", externalId: "WMT:23-TI-92537", resourceType: "asset" }],
      ]),
      timeSeriesView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
      bindingViewKinds: undefined,
    });
    expect(result.valuesByShape.box).toBeUndefined();
    const readViews = vi
      .mocked(sdk.instances.retrieve)
      .mock.calls.map(
        (c) =>
          (c[0] as { sources: Array<{ source: { externalId: string } }> }).sources[0].source
            .externalId
      );
    expect(readViews).not.toContain("Unrelated");
  });
});
