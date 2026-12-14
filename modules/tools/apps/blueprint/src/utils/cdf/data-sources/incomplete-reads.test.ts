import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { type LinkedShapeRef, fetchBindingValues } from "./binding-values";
import { loadBindingViewIndex, loadRuleViewKindsWithStatus } from "./catalog";
import { bindingValueKey } from "./resolve-binding";
import { resetViewDefinitionCachesForTests } from "./view-definitions";
import { viewKey } from "./view-ref";

// Without the retry waits: a 429 that outlasts the retries is what these tests are about.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>()),
  withDmsLeafRetry: <T>(_label: string, fn: () => Promise<T>) => fn(),
}));

type Ref = { space: string; externalId: string; version: string };
const ASSET: Ref = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO: Ref = { space: "sp_demo", externalId: "DemoAsset", version: "v1" };
const TS_VIEW: Ref = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };

const bind = (view: Ref, property: string): PropertyBinding =>
  ({
    space: view.space,
    view: view.externalId,
    version: view.version,
    property,
    extractor: "NAME",
  }) as PropertyBinding;

const raw = (ref: Ref, props: string[], implementsViews: Ref[] = []) => ({
  ...ref,
  implements: implementsViews,
  properties: Object.fromEntries(
    props.map((p) => [
      p,
      {
        container: { space: ref.space, externalId: "c" },
        containerPropertyIdentifier: p,
        type: { type: "float64" },
      },
    ])
  ),
});

const serverError = () => Object.assign(new Error("server error"), { status: 500 });

describe("failed reads are reported, not cached as empty", () => {
  let sdk: CogniteClient;
  const all = [raw(ASSET, ["name"]), raw(DEMO, ["name", "corrosionRate"], [ASSET])];

  beforeEach(() => {
    sdk = createMockCogniteClient();
    vi.mocked(sdk.views.retrieve).mockImplementation((async (refs: Ref[]) => ({
      items: all.filter((d) => refs.some((r) => viewKey(r) === viewKey(d))),
    })) as never);
    vi.mocked(sdk.views.list).mockImplementation((async () => ({ items: all })) as never);
    resetViewDefinitionCachesForTests(sdk);
  });

  it("loadBindingViewIndex is incomplete when the view list fails, and reads it again next time", async () => {
    vi.mocked(sdk.views.list).mockRejectedValueOnce(serverError());
    const first = await loadBindingViewIndex(sdk, [bind(ASSET, "corrosionRate")]);
    expect(first.complete).toBe(false);
    expect(first.implementers.get(viewKey(ASSET)) ?? []).toEqual([]);

    const second = await loadBindingViewIndex(sdk, [bind(ASSET, "corrosionRate")]);
    expect(second.complete).toBe(true);
    expect((second.implementers.get(viewKey(ASSET)) ?? []).map((d) => d.ref.externalId)).toEqual([
      "DemoAsset",
    ]);
  });

  it("loadBindingViewIndex is incomplete when a definition read fails, and reads it again", async () => {
    vi.mocked(sdk.views.retrieve).mockRejectedValueOnce(serverError());
    const first = await loadBindingViewIndex(sdk, [bind(ASSET, "name")]);
    expect(first.complete).toBe(false);
    expect(first.definitions.size).toBe(0);

    const second = await loadBindingViewIndex(sdk, [bind(ASSET, "name")]);
    expect(second.complete).toBe(true);
    expect(second.definitions.size).toBe(1);
  });

  it("a view that is confirmed missing (400) is final, not incomplete", async () => {
    vi.mocked(sdk.views.retrieve).mockRejectedValue(
      Object.assign(new Error("bad view"), { status: 400 })
    );
    const index = await loadBindingViewIndex(sdk, [bind(ASSET, "name")]);
    expect(index.complete).toBe(true);
  });

  it("loadRuleViewKindsWithStatus says when a definition could not be read", async () => {
    vi.mocked(sdk.views.retrieve).mockRejectedValueOnce(serverError());
    const groups = [
      { id: "g", rules: [{ id: "r", propertyBinding: [bind(ASSET, "name")] }] },
    ] as never;
    expect((await loadRuleViewKindsWithStatus(sdk, groups)).complete).toBe(false);
    const again = await loadRuleViewKindsWithStatus(sdk, groups);
    expect(again.complete).toBe(true);
    expect(again.kinds.get(viewKey(ASSET))).toBe("asset");
  });

  describe("fetchBindingValues", () => {
    const linked = new Map<string, LinkedShapeRef>([
      ["box-1", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);
    const bindings = new Map([["box-1", [bind(ASSET, "name")]]]);
    const input = () => ({
      bindingsByShape: bindings,
      linkedRefs: linked,
      timeSeriesView: TS_VIEW,
      bindingViewKinds: new Map([[viewKey(ASSET), "asset" as const]]),
    });
    const node = {
      instanceType: "node",
      space: "cdf_cdm",
      externalId: "asset-1",
      properties: { cdf_cdm: { "CogniteAsset/v1": { name: "Pump A" } } },
    };

    it("reports a 429 as incomplete, with the keys it could not read", async () => {
      vi.mocked(sdk.instances.retrieve).mockRejectedValue(
        Object.assign(new Error("Too Many Requests"), { status: 429 })
      );
      const result = await fetchBindingValues(sdk, input());
      expect(result.complete).toBe(false);
      expect(result.incompleteByShape).toEqual({ "box-1": [bindingValueKey(bind(ASSET, "name"))] });
      expect(result.valuesByShape).toEqual({});
    });

    it("is complete when the read works, and when DMS answers 400 (the view is not there)", async () => {
      vi.mocked(sdk.instances.retrieve).mockResolvedValue({ items: [node] } as never);
      const ok = await fetchBindingValues(sdk, input());
      expect(ok.complete).toBe(true);
      expect(ok.valuesByShape["box-1"]?.[bindingValueKey(bind(ASSET, "name"))]).toBe("Pump A");

      vi.mocked(sdk.instances.retrieve).mockRejectedValue(
        Object.assign(new Error("bad request"), { status: 400 })
      );
      const bad = await fetchBindingValues(sdk, input());
      expect(bad.complete).toBe(true);
      expect(bad.incompleteByShape).toEqual({});
    });
  });
});
