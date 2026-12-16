import { QueryClient } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as relationQuery from "./relation-query";
import {
  buildRelationReverseQueryKey,
  fetchRelationReverseBatchCached,
  hydrateRelationRefsFromQueryCache,
  readRelationReverseFromQueryCache,
} from "./relation-query-cache";

describe("relation-query-cache", () => {
  const asset = { space: "asset-space", externalId: "asset-1" };
  const view = { space: "view-space", externalId: "WorkOrder", version: "v1" };
  const linkProperty = "asset";

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("buildRelationReverseQueryKey is stable per asset+view+link", () => {
    expect(buildRelationReverseQueryKey(asset, view, linkProperty)).toEqual([
      "relation-reverse",
      "asset-space",
      "asset-1",
      "view-space",
      "WorkOrder",
      "v1",
      "asset",
    ]);
  });

  it("hydrateRelationRefsFromQueryCache copies React Query data into refs", () => {
    const queryClient = new QueryClient();
    const entry = { instances: [{ space: "x", externalId: "wo-1", version: 1 }] };
    queryClient.setQueryData(buildRelationReverseQueryKey(asset, view, linkProperty), entry);

    const shapeCache = new Map();
    const dedupeCache = new Map();
    const ok = hydrateRelationRefsFromQueryCache(
      queryClient,
      asset,
      view,
      linkProperty,
      ["shape-1:WorkOrder"],
      shapeCache,
      dedupeCache
    );

    expect(ok).toBe(true);
    expect(shapeCache.get("shape-1:WorkOrder")).toEqual(entry);
    expect(dedupeCache.size).toBe(1);
    expect(readRelationReverseFromQueryCache(queryClient, asset, view, linkProperty)).toEqual(
      entry
    );
  });

  it("hydrateRelationRefsFromQueryCache returns false on cache miss", () => {
    const queryClient = new QueryClient();
    const shapeCache = new Map();
    const dedupeCache = new Map();
    const ok = hydrateRelationRefsFromQueryCache(
      queryClient,
      asset,
      view,
      linkProperty,
      ["shape-miss"],
      shapeCache,
      dedupeCache
    );
    expect(ok).toBe(false);
    expect(shapeCache.size).toBe(0);
  });

  it("hydrateRelationRefsFromQueryCache with empty key list still updates dedupe cache", () => {
    const queryClient = new QueryClient();
    const entry = { instances: [{ space: "x", externalId: "wo-1", version: 1 }] };
    queryClient.setQueryData(buildRelationReverseQueryKey(asset, view, linkProperty), entry);

    const shapeCache = new Map();
    const dedupeCache = new Map();
    const ok = hydrateRelationRefsFromQueryCache(
      queryClient,
      asset,
      view,
      linkProperty,
      [],
      shapeCache,
      dedupeCache
    );

    expect(ok).toBe(true);
    expect(shapeCache.size).toBe(0);
    expect(dedupeCache.size).toBe(1);
  });

  it("fetchRelationReverseBatchCached fetches only uncached assets in a mixed batch", async () => {
    const queryClient = new QueryClient();
    const cachedAsset = { space: "asset-space", externalId: "asset-cached" };
    const pendingAsset = { space: "asset-space", externalId: "asset-pending" };
    const cachedEntry = { instances: [{ space: "x", externalId: "wo-cached", version: 1 }] };
    const pendingEntry = { instances: [{ space: "x", externalId: "wo-pending", version: 1 }] };

    queryClient.setQueryData(
      buildRelationReverseQueryKey(cachedAsset, view, linkProperty),
      cachedEntry
    );

    vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(
      new Map([["asset-space/asset-pending", pendingEntry]])
    );

    const result = await fetchRelationReverseBatchCached(
      queryClient,
      {} as never,
      [cachedAsset, pendingAsset],
      view,
      linkProperty
    );

    expect(result.get("asset-space/asset-cached")).toEqual(cachedEntry);
    expect(result.get("asset-space/asset-pending")).toEqual(pendingEntry);
    expect(relationQuery.queryReverseRelationsBatch).toHaveBeenCalledWith(
      {} as never,
      [pendingAsset],
      view,
      linkProperty
    );
  });

  it("fetchRelationReverseBatchCached returns empty map for empty asset list", async () => {
    const queryClient = new QueryClient();
    const result = await fetchRelationReverseBatchCached(
      queryClient,
      {} as never,
      [],
      view,
      linkProperty
    );
    expect(result.size).toBe(0);
  });

  it("fetchRelationReverseBatchCached uses empty instances when batch omits asset key", async () => {
    const queryClient = new QueryClient();
    vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(new Map());

    const result = await fetchRelationReverseBatchCached(
      queryClient,
      {} as never,
      [asset],
      view,
      linkProperty
    );

    expect(result.get("asset-space/asset-1")).toEqual({ instances: [] });
  });

  it("fetchRelationReverseBatchCached reuses in-flight batch promise", async () => {
    const queryClient = new QueryClient();
    let resolveBatch!: (value: Map<string, relationQuery.RelationQueryResult>) => void;
    const batchPromise = new Promise<Map<string, relationQuery.RelationQueryResult>>((resolve) => {
      resolveBatch = resolve;
    });
    const batchSpy = vi
      .spyOn(relationQuery, "queryReverseRelationsBatch")
      .mockReturnValue(batchPromise);

    const pendingAsset = { space: "asset-space", externalId: "asset-pending" };
    const first = fetchRelationReverseBatchCached(
      queryClient,
      {} as never,
      [pendingAsset],
      view,
      linkProperty
    );
    const second = fetchRelationReverseBatchCached(
      queryClient,
      {} as never,
      [{ space: "asset-space", externalId: "asset-other" }],
      view,
      linkProperty
    );

    resolveBatch(
      new Map([
        [
          "asset-space/asset-pending",
          { instances: [{ space: "x", externalId: "wo-1", version: 1 }] },
        ],
        [
          "asset-space/asset-other",
          { instances: [{ space: "x", externalId: "wo-2", version: 1 }] },
        ],
      ])
    );

    const [firstResult, secondResult] = await Promise.all([first, second]);
    expect(batchSpy).toHaveBeenCalledTimes(1);
    expect(firstResult.get("asset-space/asset-pending")?.instances).toHaveLength(1);
    expect(secondResult.get("asset-space/asset-other")?.instances).toHaveLength(1);
  });

  it("fetchRelationReverseBatchCached returns cached assets without network", async () => {
    const queryClient = new QueryClient();
    const cached = { instances: [{ space: "x", externalId: "wo-1", version: 1 }] };
    queryClient.setQueryData(buildRelationReverseQueryKey(asset, view, linkProperty), cached);

    const client = {} as never;
    const batchSpy = vi.fn();
    vi.doMock("./relation-query", () => ({
      queryReverseRelationsBatch: batchSpy,
    }));

    const result = await fetchRelationReverseBatchCached(
      queryClient,
      client,
      [asset],
      view,
      linkProperty
    );

    expect(result.get("asset-space/asset-1")).toEqual(cached);
  });

  describe("fetchRelationReverseBatchCached setQueryData guard", () => {
    it("does not write empty non-error results to React Query cache", async () => {
      const queryClient = new QueryClient();
      const setQueryDataSpy = vi.spyOn(queryClient, "setQueryData");
      vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(
        new Map([["asset-space/asset-1", { instances: [] }]])
      );

      const result = await fetchRelationReverseBatchCached(
        queryClient,
        {} as never,
        [asset],
        view,
        linkProperty
      );

      expect(result.get("asset-space/asset-1")).toEqual({ instances: [] });
      expect(setQueryDataSpy).not.toHaveBeenCalled();
      expect(
        readRelationReverseFromQueryCache(queryClient, asset, view, linkProperty)
      ).toBeUndefined();
    });

    it("writes non-empty results to React Query cache", async () => {
      const queryClient = new QueryClient();
      const setQueryDataSpy = vi.spyOn(queryClient, "setQueryData");
      const entry = {
        instances: [{ space: "wo-space", externalId: "wo-1", version: 1 }],
      };
      vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(
        new Map([["asset-space/asset-1", entry]])
      );

      await fetchRelationReverseBatchCached(queryClient, {} as never, [asset], view, linkProperty);

      await vi.waitFor(() => {
        expect(setQueryDataSpy).toHaveBeenCalledWith(
          buildRelationReverseQueryKey(asset, view, linkProperty),
          entry,
          { updatedAt: expect.any(Number) }
        );
      });
      expect(readRelationReverseFromQueryCache(queryClient, asset, view, linkProperty)).toEqual(
        entry
      );
    });

    it("does not write error results to React Query cache", async () => {
      const queryClient = new QueryClient();
      const setQueryDataSpy = vi.spyOn(queryClient, "setQueryData");
      const entry = {
        instances: [],
        error: {
          message: "View not found",
          view: "WorkOrder",
          linkProperty: "asset",
        },
      };
      vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(
        new Map([["asset-space/asset-1", entry]])
      );

      const result = await fetchRelationReverseBatchCached(
        queryClient,
        {} as never,
        [asset],
        view,
        linkProperty
      );

      expect(result.get("asset-space/asset-1")).toEqual(entry);
      expect(setQueryDataSpy).not.toHaveBeenCalled();
      expect(
        readRelationReverseFromQueryCache(queryClient, asset, view, linkProperty)
      ).toBeUndefined();
    });

    it("flushes large batch cache writes in timed chunks", async () => {
      const queryClient = new QueryClient();
      const setQueryDataSpy = vi.spyOn(queryClient, "setQueryData");
      const assets = Array.from({ length: 55 }, (_, i) => ({
        space: "asset-space",
        externalId: `asset-${i}`,
      }));
      const batchMap = new Map(
        assets.map((assetRef) => [
          `${assetRef.space}/${assetRef.externalId}`,
          {
            instances: [{ space: "wo-space", externalId: `wo-${assetRef.externalId}`, version: 1 }],
          },
        ])
      );
      vi.spyOn(relationQuery, "queryReverseRelationsBatch").mockResolvedValue(batchMap);

      await fetchRelationReverseBatchCached(queryClient, {} as never, assets, view, linkProperty);

      await vi.waitFor(() => {
        expect(setQueryDataSpy.mock.calls.length).toBeGreaterThanOrEqual(55);
      });
    });
  });
});
