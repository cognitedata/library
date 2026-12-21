import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { loadBindingViewIndex, loadRuleViewKindsWithStatus } from "./catalog";
import { resetViewDefinitionCachesForTests } from "./view-definitions";
import { viewKey } from "./view-ref";

vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>()),
  withDmsLeafRetry: <T>(_label: string, fn: () => Promise<T>) => fn(),
}));

type Ref = { space: string; externalId: string; version: string };
const ASSET: Ref = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO: Ref = { space: "sp_demo", externalId: "DemoAsset", version: "v1" };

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
    vi.mocked(sdk.views.list).mockResolvedValue({ items: all } as never);
    resetViewDefinitionCachesForTests(sdk);
  });

  it("loadBindingViewIndex reports incomplete on 500 and retries next call", async () => {
    vi.mocked(sdk.views.list).mockRejectedValueOnce(serverError());
    const first = await loadBindingViewIndex(sdk, [bind(ASSET, "corrosionRate")]);
    expect(first.complete).toBe(false);

    const second = await loadBindingViewIndex(sdk, [bind(ASSET, "corrosionRate")]);
    expect(second.complete).toBe(true);
    expect((second.implementers.get(viewKey(ASSET)) ?? []).map((d) => d.ref.externalId)).toEqual([
      "DemoAsset",
    ]);
  });

  it("treats confirmed missing view (400) as final and reports failed rule view kinds", async () => {
    vi.mocked(sdk.views.retrieve).mockRejectedValueOnce(
      Object.assign(new Error("bad view"), { status: 400 })
    );
    expect((await loadBindingViewIndex(sdk, [bind(ASSET, "name")])).complete).toBe(true);

    resetViewDefinitionCachesForTests(sdk);
    vi.mocked(sdk.views.retrieve).mockRejectedValueOnce(serverError());
    const groups = [
      { id: "g", rules: [{ id: "r", propertyBinding: [bind(ASSET, "name")] }] },
    ] as never;
    expect((await loadRuleViewKindsWithStatus(sdk, groups)).complete).toBe(false);
    expect((await loadRuleViewKindsWithStatus(sdk, groups)).complete).toBe(true);
  });
});
