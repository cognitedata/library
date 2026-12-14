import { waitWhileNavigatorInteractionPaused } from "@/Blueprint/Navigator/navigator-interaction-gate";
import {
  type RelationQueryResult,
  queryReverseRelations,
  queryReverseRelationsBatch,
  relationFetchDedupeKey,
} from "@/Blueprint/utils/relation-query";
import { withAnnotationFetchLock } from "@/ornate/shapes/file-url/cdf";
import type { CogniteClient } from "@cognite/sdk";
import type { QueryClient } from "@tanstack/react-query";

export const RELATION_REVERSE_STALE_MS = 60_000;

type RelationCacheEntry = {
  instances?: unknown[];
  error?: import("@/Blueprint/utils/relation-query").RelationQueryError;
};

type AssetRef = { space: string; externalId: string };
type RelationViewRef = { space: string; externalId: string; version: string };

/** Shared React Query key for reverse-relation data (overlay, eval, relation card). */
export function buildRelationReverseQueryKey(
  assetRef: AssetRef,
  relationView: RelationViewRef,
  linkProperty: string
) {
  return [
    "relation-reverse",
    assetRef.space,
    assetRef.externalId,
    relationView.space,
    relationView.externalId,
    relationView.version,
    linkProperty,
  ] as const;
}

export function readRelationReverseFromQueryCache(
  queryClient: QueryClient,
  assetRef: AssetRef,
  relationView: RelationViewRef,
  linkProperty: string
): RelationQueryResult | undefined {
  return queryClient.getQueryData<RelationQueryResult>(
    buildRelationReverseQueryKey(assetRef, relationView, linkProperty)
  );
}

/** Fetch one asset's reverse relations via React Query (dedupes in-flight + cache hits). */
export async function fetchRelationReverseCached(
  queryClient: QueryClient,
  client: CogniteClient,
  assetRef: AssetRef,
  relationView: RelationViewRef,
  linkProperty: string
): Promise<RelationQueryResult> {
  return queryClient.fetchQuery({
    queryKey: buildRelationReverseQueryKey(assetRef, relationView, linkProperty),
    queryFn: () =>
      withAnnotationFetchLock(() =>
        queryReverseRelations(client, assetRef, relationView, linkProperty)
      ),
    staleTime: RELATION_REVERSE_STALE_MS,
  });
}

const batchInflight = new Map<string, Promise<Map<string, RelationQueryResult>>>();

function batchGroupKey(relationView: RelationViewRef, linkProperty: string): string {
  return `${relationView.space}/${relationView.externalId}/${relationView.version}|${linkProperty}`;
}

/**
 * Batch-fetch reverse relations, writing each asset result into React Query cache.
 * Reuses in-flight batch promises across overlapping eval / prefetch passes.
 */
export async function fetchRelationReverseBatchCached(
  queryClient: QueryClient,
  client: CogniteClient,
  assetRefs: AssetRef[],
  relationView: RelationViewRef,
  linkProperty: string
): Promise<Map<string, RelationQueryResult>> {
  if (!assetRefs.length) return new Map();

  const pending: AssetRef[] = [];
  const resultMap = new Map<string, RelationQueryResult>();

  for (const assetRef of assetRefs) {
    const cached = readRelationReverseFromQueryCache(
      queryClient,
      assetRef,
      relationView,
      linkProperty
    );
    const assetKey = `${assetRef.space}/${assetRef.externalId}`;
    if (cached) {
      resultMap.set(assetKey, cached);
    } else {
      pending.push(assetRef);
    }
  }

  if (!pending.length) return resultMap;

  await waitWhileNavigatorInteractionPaused();

  const groupKey = batchGroupKey(relationView, linkProperty);
  let batchPromise = batchInflight.get(groupKey);
  if (!batchPromise) {
    batchPromise = withAnnotationFetchLock(() =>
      queryReverseRelationsBatch(client, pending, relationView, linkProperty)
    ).finally(() => {
      batchInflight.delete(groupKey);
    });
    batchInflight.set(groupKey, batchPromise);
  }

  const batchResult = await batchPromise;

  // Populate resultMap synchronously (caller needs it now).
  // Collect setQueryData writes separately — each one triggers scheduleGc →
  // window.setTimeout(gcFn, 5min), and calling it 780+ times synchronously
  // blocks the main thread for ~80ms. Flush in 50-entry chunks via setTimeout
  // so the browser can yield between them.
  const deferred: Array<() => void> = [];
  const now = Date.now();
  for (const assetRef of pending) {
    const assetKey = `${assetRef.space}/${assetRef.externalId}`;
    const entry = batchResult.get(assetKey) ?? { instances: [] };
    resultMap.set(assetKey, entry);
    if (!entry.error && (entry.instances?.length ?? 0) > 0) {
      const key = buildRelationReverseQueryKey(assetRef, relationView, linkProperty);
      const captured = entry;
      deferred.push(() => queryClient.setQueryData(key, captured, { updatedAt: now }));
    }
  }

  if (deferred.length > 0) {
    const CHUNK = 50;
    const flush = (start: number) => {
      const end = Math.min(start + CHUNK, deferred.length);
      for (let i = start; i < end; i++) deferred[i]();
      if (end < deferred.length) setTimeout(() => flush(end), 0);
    };
    setTimeout(() => flush(0), 0);
  }

  return resultMap;
}

/** Populate module-level dedupe + per-shape caches from React Query (instant overlay paint). */
export function hydrateRelationRefsFromQueryCache(
  queryClient: QueryClient,
  assetRef: AssetRef,
  relationView: RelationViewRef,
  linkProperty: string,
  shapeCacheKeys: string[],
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>
): boolean {
  const cached = readRelationReverseFromQueryCache(
    queryClient,
    assetRef,
    relationView,
    linkProperty
  );
  if (!cached) return false;

  const dedupeKey = relationFetchDedupeKey(assetRef, relationView, linkProperty);
  relationDataByDedupe.set(dedupeKey, cached);
  for (const cacheKey of shapeCacheKeys) {
    relationDataCache.set(cacheKey, cached);
  }
  return true;
}
