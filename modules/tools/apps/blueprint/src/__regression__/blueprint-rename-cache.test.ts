/**
 * REGRESSION: blueprint rename must survive DMS eventual consistency in React Query caches.
 *
 * After save, listBlueprints invalidate can refetch a stale name from DMS and overwrite the cache.
 * fetchBlueprintDefinition refetch on navigate/focus can replay an old name into Recoil via BlueprintPage.
 *
 * LOCK: applySaveBlueprintCacheUpdates must keep double-setQueryData for listBlueprints and
 * pre-seed fetchBlueprintDefinition with variables.name before refetchType:"none" invalidation.
 */

import { applySaveBlueprintCacheUpdates } from "@/Blueprint/hooks/useMutation/saveBlueprintCacheUpdates";
import {
  latestBlueprintNetworkFlatShapeCount,
  latestBlueprintNetworkTsCount,
  recordBlueprintNetworkShapeCounts,
} from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import {
  getFetchBlueprintDefinitionQueryKey,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { collectCanvasTsExternalIds } from "@/Blueprint/utils/canvas-timeseries-ids";
import { QueryClient } from "@tanstack/react-query";
import { describe, expect, it, vi } from "vitest";

const viewerUser = { email: "user@test.com", role: "viewer" as const };

function listRef(name: string): BlueprintReference {
  return {
    externalId: "bp-rename",
    name,
    lastOpened: 1,
    createdBy: viewerUser,
  };
}

function savedDefinition(name: string): BlueprintDefinition {
  return {
    externalId: "bp-rename",
    name,
    ornateShapes: [],
    shapeRuleGroups: {},
    ruleGroups: [],
    ruleBundles: [],
    nonPDFFiles: [],
    timeSeriesTags: [],
    createdBy: viewerUser,
    lastOpened: 1,
  };
}

describe("applySaveBlueprintCacheUpdates", () => {
  it("re-applies saved name to listBlueprints after invalidate returns stale DMS data", async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    queryClient.setQueryData<BlueprintReference[]>(
      [useListBlueprintsName],
      [listRef("Old Name"), listRef("Other Blueprint")]
    );

    vi.spyOn(queryClient, "invalidateQueries").mockImplementation(async (filters) => {
      if (filters?.queryKey?.[0] === useListBlueprintsName) {
        queryClient.setQueryData<BlueprintReference[]>(
          [useListBlueprintsName],
          [listRef("Old Name")]
        );
      }
    });

    await applySaveBlueprintCacheUpdates(queryClient, savedDefinition("New Name"));

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.find((bp) => bp.externalId === "bp-rename")?.name).toBe("New Name");
  });

  it("seeds fetchBlueprintDefinition cache with the saved name before stale invalidation", async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const fetchKey = getFetchBlueprintDefinitionQueryKey("bp-rename");
    queryClient.setQueryData(fetchKey, {
      definition: savedDefinition("Old Name"),
      reference: listRef("Old Name"),
    });

    await applySaveBlueprintCacheUpdates(queryClient, savedDefinition("New Name"));

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(fetchKey);
    expect(cached?.definition.name).toBe("New Name");
    expect(cached?.reference.name).toBe("New Name");
  });

  it("seeds fetchBlueprintDefinition cache with saved rule graph (AI create / structural save)", async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const fetchKey = getFetchBlueprintDefinitionQueryKey("bp-rename");
    queryClient.setQueryData(fetchKey, {
      definition: savedDefinition("Before"),
      reference: listRef("Before"),
    });

    const saved = savedDefinition("After");
    saved.ruleGroups = [
      {
        id: "rg-new",
        name: "AI Rule",
        enabled: true,
        rules: [
          {
            id: "rule-1",
            type: "single",
            expression: 'name == "test"',
            output: { fill: "#ff0000" },
            propertyBinding: [
              {
                space: "s",
                view: "Asset",
                version: "v1",
                property: "name",
                extractor: "NAME",
              },
            ],
          },
        ],
      },
    ];
    saved.shapeRuleGroups = { "shape-1": ["rg-new"] };

    await applySaveBlueprintCacheUpdates(queryClient, saved);

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(fetchKey);
    expect(cached?.definition.ruleGroups).toHaveLength(1);
    expect(cached?.definition.ruleGroups?.[0]?.name).toBe("AI Rule");
    expect(cached?.definition.shapeRuleGroups?.["shape-1"]).toEqual(["rg-new"]);
  });

  it("trusts saved ornateShapes over stale cache (no shape-count merge heuristic)", async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const fetchKey = getFetchBlueprintDefinitionQueryKey("bp-ts");
    const withTs: BlueprintDefinition = {
      ...savedDefinition("With TS"),
      externalId: "bp-ts",
      ornateShapes: [
        { className: "Rect", attrs: { id: "asset-1", type: "RECT" }, children: [] },
        {
          className: "Rect",
          attrs: {
            id: "ts-1",
            type: "RECT",
            coreTimeseriesExternalId: "ts-ext-1",
          },
          children: [],
        },
      ],
    };
    const withoutTs: BlueprintDefinition = {
      ...savedDefinition("Without TS"),
      externalId: "bp-ts",
      ornateShapes: [{ className: "Rect", attrs: { id: "asset-1", type: "RECT" }, children: [] }],
    };
    queryClient.setQueryData(fetchKey, {
      definition: withTs,
      reference: listRef("With TS"),
    });

    await applySaveBlueprintCacheUpdates(queryClient, withoutTs);

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
    }>(fetchKey);
    expect(collectCanvasTsExternalIds(cached?.definition.ornateShapes).size).toBe(0);
    expect(cached?.definition.ornateShapes?.length).toBe(1);
  });

  it("updates network flat/TS baseline when save has fewer shapes (delete+save must not poison-cache refetch)", async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const bpId = "bp-delete-save";
    const fetchKey = getFetchBlueprintDefinitionQueryKey(bpId);

    // Simulate prior network load with more shapes than the post-delete save.
    recordBlueprintNetworkShapeCounts(bpId, { tsCount: 0, flatShapeCount: 5 });
    queryClient.setQueryData(fetchKey, {
      definition: savedDefinition("Before delete"),
      reference: listRef("Before delete"),
    });

    const afterDelete: BlueprintDefinition = {
      ...savedDefinition("After delete"),
      externalId: bpId,
      ornateShapes: [
        { className: "Rect", attrs: { id: "shape-1", type: "RECT" }, children: [] },
        { className: "Rect", attrs: { id: "shape-2", type: "RECT" }, children: [] },
      ],
    };

    await applySaveBlueprintCacheUpdates(queryClient, afterDelete);

    expect(latestBlueprintNetworkFlatShapeCount(bpId)).toBe(2);
    expect(latestBlueprintNetworkTsCount(bpId)).toBe(0);
  });
});
