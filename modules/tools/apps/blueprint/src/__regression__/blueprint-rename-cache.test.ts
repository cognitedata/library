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
});
