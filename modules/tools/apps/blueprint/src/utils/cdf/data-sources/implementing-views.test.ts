import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { buildDataSourceCatalog, loadBindingViewIndex } from "./catalog";
import {
  type BindingViewIndex,
  bindingIssues,
  bindingViewCandidates,
  canonicalBinding,
  resolveBindingView,
} from "./resolve-binding";
import type { SourceViewDefinition } from "./view-definitions";
import { resetViewDefinitionCachesForTests } from "./view-definitions";
import { viewKey } from "./view-ref";

type Ref = { space: string; externalId: string; version: string };
const ASSET: Ref = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO: Ref = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };
const OTHER: Ref = { space: "sp_other", externalId: "OtherAsset", version: "v1" };
const UNRELATED: Ref = { space: "sp_x", externalId: "Unrelated", version: "v1" };

const def = (ref: Ref, props: string[], chain: Ref[] = []): SourceViewDefinition => ({
  ref,
  implementsChain: chain,
  kind: "asset",
  properties: props.map((identifier) => ({ identifier, category: "text" as never })),
});

const bind = (view: Ref, property: string, extractor = "NAME"): PropertyBinding =>
  ({
    space: view.space,
    view: view.externalId,
    version: view.version,
    property,
    extractor,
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

  it("uses the bound view when it defines the property", () => {
    const index = indexOf([
      def(ASSET, ["name", "riskCategory"]),
      def(DEMO, ["riskCategory"], [ASSET]),
    ]);
    expect(resolveBindingView(bind(ASSET, "riskCategory"), index)?.view).toEqual(ASSET);
  });

  it("uses an implementing view when the bound view lacks the property", () => {
    const index = indexOf([base, def(DEMO, ["name", "corrosionRate"], [ASSET])]);
    expect(resolveBindingView(bind(ASSET, "corrosionRate"), index)?.view).toEqual(DEMO);
  });

  it("matches the property name case-insensitively", () => {
    const index = indexOf([base, def(DEMO, ["CorrosionRate"], [ASSET])]);
    const found = resolveBindingView(bind(ASSET, "corrosionrate"), index);
    expect(found?.view).toEqual(DEMO);
    expect(found?.match).toEqual({ name: "CorrosionRate", how: "case" });
  });

  it("picks the implementing view that has data, then the sorted first", () => {
    const index = indexOf([
      base,
      def(OTHER, ["corrosionRate"], [ASSET]),
      def(DEMO, ["corrosionRate"], [ASSET]),
    ]);
    const binding = bind(ASSET, "corrosionRate");
    // Sorted by space: sp_blueprint_demo < sp_other.
    expect(resolveBindingView(binding, index)?.view).toEqual(DEMO);
    expect(resolveBindingView(binding, index, (view) => view.space === "sp_other")?.view).toEqual(
      OTHER
    );
    expect(resolveBindingView(binding, index, () => false)?.view).toEqual(DEMO);
  });

  it("never uses a view that does not implement the bound view", () => {
    const index = indexOf([base, def(UNRELATED, ["corrosionRate"])]);
    expect(resolveBindingView(bind(ASSET, "corrosionRate"), index)).toBeUndefined();
    expect(bindingViewCandidates(bind(ASSET, "corrosionRate"), index).candidates).toEqual([]);
  });
});

describe("canonicalBinding", () => {
  const base = def(ASSET, ["name"]);

  it("re-points at the one implementing view that defines the property", () => {
    const index = indexOf([base, def(DEMO, ["corrosionRate"], [ASSET])]);
    expect(canonicalBinding(bind(ASSET, "corrosionRate"), index)).toMatchObject({
      space: DEMO.space,
      view: DEMO.externalId,
      version: DEMO.version,
      property: "corrosionRate",
    });
  });

  it("leaves it alone with two implementers, none, or when the bound view defines it", () => {
    const two = indexOf([
      base,
      def(DEMO, ["corrosionRate"], [ASSET]),
      def(OTHER, ["corrosionRate"], [ASSET]),
    ]);
    const binding = bind(ASSET, "corrosionRate");
    expect(canonicalBinding(binding, two)).toBe(binding);
    expect(canonicalBinding(binding, indexOf([base]))).toBe(binding);
    const own = bind(ASSET, "name");
    expect(canonicalBinding(own, indexOf([base, def(DEMO, ["name"], [ASSET])]))).toBe(own);
  });
});

describe("bindingIssues", () => {
  it("says when nothing resolves, and stays quiet otherwise", () => {
    const index = indexOf([def(ASSET, ["name"]), def(DEMO, ["riskCategory"], [ASSET])]);
    const issues = bindingIssues(
      {
        propertyBinding: [
          bind(ASSET, "corrosionRate"),
          bind(ASSET, "riskCategory"),
          bind(ASSET, "name"),
        ],
      },
      index
    );
    expect(issues).toHaveLength(1);
    expect(issues[0].message).toBe(
      "Corrosion Rate isn't in CogniteAsset or the views that extend it"
    );
  });
});

describe("implementing views from the project's views", () => {
  let sdk: CogniteClient;
  const raw = (ref: Ref, props: string[], implementsRefs: Ref[]) => ({
    ...ref,
    implements: implementsRefs,
    properties: Object.fromEntries(
      props.map((p) => [
        p,
        {
          container: { space: ref.space, externalId: "c" },
          containerPropertyIdentifier: p,
          type: { type: "text" },
        },
      ])
    ),
  });
  const MID: Ref = { space: "sp_mid", externalId: "MidAsset", version: "v1" };

  beforeEach(() => {
    sdk = createMockCogniteClient();
    const all = [
      raw(ASSET, ["name"], []),
      raw(MID, ["name"], [ASSET]),
      raw(DEMO, ["name", "corrosionRate"], [MID]),
      raw(UNRELATED, ["corrosionRate"], []),
    ];
    vi.mocked(sdk.views.retrieve).mockImplementation((async (refs: Ref[]) => ({
      items: all.filter((d) => refs.some((r) => viewKey(r) === viewKey(d))),
    })) as never);
    vi.mocked(sdk.views.list).mockImplementation((async () => ({ items: all })) as never);
    resetViewDefinitionCachesForTests(sdk);
  });

  it("finds views that implement the bound view, through any depth", async () => {
    const index = await loadBindingViewIndex(sdk, [bind(ASSET, "corrosionRate")]);
    expect((index.implementers.get(viewKey(ASSET)) ?? []).map((d) => d.ref.externalId)).toEqual([
      "BlueprintDemoAsset",
      "MidAsset",
    ]);
    expect(resolveBindingView(bind(ASSET, "corrosionRate"), index)?.view).toEqual(DEMO);
  });

  it("does not list views when every property is in its own view", async () => {
    await loadBindingViewIndex(sdk, [bind(ASSET, "name")]);
    expect(sdk.views.list).not.toHaveBeenCalled();
  });

  it("puts the implementers on the catalog", async () => {
    const catalog = await buildDataSourceCatalog(sdk, {
      kind: "asset",
      configuredView: DEMO,
      ruleGroups: [
        {
          id: "g",
          name: "G",
          rules: [
            {
              id: "r",
              expression: "corrosionRate > 1",
              propertyBinding: [bind(ASSET, "corrosionRate")],
            },
          ],
        },
      ] as never,
    });
    expect(catalog.implementers.get(viewKey(ASSET))?.length).toBe(2);
    expect(bindingIssues({ propertyBinding: [bind(ASSET, "corrosionRate")] }, catalog)).toEqual([]);
  });
});
