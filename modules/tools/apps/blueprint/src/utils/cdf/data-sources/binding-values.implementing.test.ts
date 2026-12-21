import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import { type LinkedShapeRef, fetchBindingValues } from "./binding-values";
import { bindingValueKey } from "./resolve-binding";
import { resetViewDefinitionCachesForTests } from "./view-definitions";

const ASSET = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };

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

describe("fetchBindingValues: views that extend the bound view", () => {
  it("reads properties the bound view lacks from an implementing view", async () => {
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
    ];
    vi.mocked(sdk.views.retrieve).mockImplementation((async (
      refs: Array<{ externalId: string }>
    ) => ({
      items: defs.filter((d) => refs.some((r) => r.externalId === d.externalId)),
    })) as never);
    vi.mocked(sdk.views.list).mockResolvedValue({ items: defs } as never);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({
      items: [
        {
          instanceType: "node",
          space: "valhall-assets",
          externalId: "WMT:23-TI-92537",
          properties: {
            sp_blueprint_demo: { "BlueprintDemoAsset/v1": { riskCategory: 3, corrosionRate: 5 } },
          },
        },
      ],
    } as never);
    resetViewDefinitionCachesForTests(sdk);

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

    expect(result.valuesByShape.box?.[bindingValueKey(corrosion)]).toBe(5);
    expect(result.valuesByShape.box?.[bindingValueKey(risk)]).toBe(3);
  });
});
