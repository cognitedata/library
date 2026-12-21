import type { PropertyBinding } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import { type BindingViewIndex, resolveBindingView } from "./resolve-binding";
import type { SourceViewDefinition } from "./view-definitions";
import { viewKey } from "./view-ref";

type Ref = { space: string; externalId: string; version: string };
const ASSET: Ref = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO: Ref = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };

const def = (ref: Ref, props: string[], chain: Ref[] = []): SourceViewDefinition => ({
  ref,
  implementsChain: chain,
  kind: "asset",
  properties: props.map((identifier) => ({ identifier, category: "text" as never })),
});

const bind = (view: Ref, property: string): PropertyBinding =>
  ({
    space: view.space,
    view: view.externalId,
    version: view.version,
    property,
    extractor: "NAME",
  }) as PropertyBinding;

function indexOf(defs: SourceViewDefinition[]): BindingViewIndex {
  const definitions = new Map(defs.map((d) => [viewKey(d.ref), d]));
  const implementers = new Map<string, SourceViewDefinition[]>();
  for (const d of defs) {
    for (const parent of d.implementsChain) {
      const list = implementers.get(viewKey(parent)) ?? [];
      list.push(d);
      implementers.set(viewKey(parent), list);
    }
  }
  return { definitions, implementers };
}

describe("resolveBindingView", () => {
  const base = def(ASSET, ["name"]);

  it("uses the bound view when it defines the property, else an implementing view", () => {
    const index = indexOf([
      def(ASSET, ["name", "riskCategory"]),
      def(DEMO, ["corrosionRate"], [ASSET]),
    ]);
    expect(resolveBindingView(bind(ASSET, "riskCategory"), index)?.view).toEqual(ASSET);
    expect(resolveBindingView(bind(ASSET, "corrosionRate"), index)?.view).toEqual(DEMO);
  });

  it("matches property names case-insensitively", () => {
    const index = indexOf([base, def(DEMO, ["CorrosionRate"], [ASSET])]);
    const found = resolveBindingView(bind(ASSET, "corrosionrate"), index);
    expect(found?.view).toEqual(DEMO);
    expect(found?.match).toEqual({ name: "CorrosionRate", how: "case" });
  });
});
