import {
  isNavigatorInteractionPaused,
  waitWhileNavigatorInteractionPaused,
} from "@/Blueprint/Navigator/navigator-interaction-gate";
import { type ViewReference, mergeAllNodeViewProps } from "@/utils/cdf";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import { assertCDFNode } from "@/utils/cdf/type-guards";
import type { CogniteClient, FilterDefinition } from "@cognite/sdk";

export const RELATION_REVERSE_CONTAINS_ANY_MAX = 100;

export interface DmsInstance {
  space: string;
  externalId: string;
  version: number;
  properties?: Record<string, unknown>;
}

export interface RelationQueryError {
  message: string;
  view: string;
  linkProperty: string;
}

export interface RelationQueryResult {
  instances: DmsInstance[];
  error?: RelationQueryError;
}

type AssetRef = { space: string; externalId: string };

/** Dedupe key: one DMS query per linked asset + relation view + link property (not per canvas shape). */
export function relationFetchDedupeKey(
  assetRef: AssetRef,
  relationView: { space: string; externalId: string; version: string },
  linkProperty: string
): string {
  return `${assetRef.space}/${assetRef.externalId}|${relationView.space}/${relationView.externalId}/${relationView.version}|${linkProperty}`;
}

function assetKey(asset: AssetRef): string {
  return `${asset.space}/${asset.externalId}`;
}

/** One DMS node may appear multiple times per asset when linkProperty is a list with repeated or multi-space refs. */
function dedupeInstancesBySpaceExternalId(instances: DmsInstance[]): DmsInstance[] {
  const seen = new Set<string>();
  const out: DmsInstance[] = [];
  for (const inst of instances) {
    const id = `${inst.space}/${inst.externalId}`;
    if (seen.has(id)) continue;
    seen.add(id);
    out.push(inst);
  }
  return out;
}

/** Match link ref to a queried asset key; externalId-only fallback when exact space/key misses. */
function resolveQueriedAssetKey(
  ref: { space?: string; externalId: string },
  queriedAssetKeys: Set<string>
): string | undefined {
  const exactKey = `${ref.space ?? ""}/${ref.externalId}`;
  if (queriedAssetKeys.has(exactKey)) return exactKey;

  for (const queriedKey of queriedAssetKeys) {
    const slashIndex = queriedKey.lastIndexOf("/");
    const queriedExternalId = slashIndex >= 0 ? queriedKey.slice(slashIndex + 1) : queriedKey;
    if (queriedExternalId === ref.externalId) return queriedKey;
  }

  return undefined;
}

/**
 * Query reverse direct relations: find all instances of a view where a link property
 * contains (references) a specific asset.
 *
 * @param client - Cognite SDK client
 * @param assetRef - Asset reference { space, externalId }
 * @param relationView - View to query { space, externalId, version }
 * @param linkProperty - Property name on relationView that references the asset
 * @param limit - Page size for DMS queries (default 1000)
 * @returns DmsInstance[] on success, or error details on failure
 */
export async function queryReverseRelations(
  client: CogniteClient,
  assetRef: AssetRef,
  relationView: { space: string; externalId: string; version: string },
  linkProperty: string,
  limit = 1000
): Promise<RelationQueryResult> {
  return (
    (await queryReverseRelationsBatch(client, [assetRef], relationView, linkProperty, limit)).get(
      assetKey(assetRef)
    ) ?? { instances: [] }
  );
}

/**
 * Single-chunk batch query (max RELATION_REVERSE_CONTAINS_ANY_MAX asset refs per DMS call).
 * Fan-out assigns each returned instance to the correct asset via linkProperty, with
 * externalId-only fallback when the link ref omits or mismatches space.
 */
export async function queryReverseRelationsBatchChunk(
  client: CogniteClient,
  assetRefs: AssetRef[],
  relationView: { space: string; externalId: string; version: string },
  linkProperty: string,
  limit = 1000
): Promise<Map<string, RelationQueryResult>> {
  const resultMap = new Map<string, RelationQueryResult>();
  if (!assetRefs.length) return resultMap;

  try {
    const filter: FilterDefinition = {
      containsAny: {
        property: [
          relationView.space,
          `${relationView.externalId}/${relationView.version}`,
          linkProperty,
        ],
        values: assetRefs.map((a) => ({ space: a.space, externalId: a.externalId })),
      },
    };

    const allInstances: DmsInstance[] = [];
    let cursor: string | undefined;
    const viewRef: ViewReference = {
      space: relationView.space,
      externalId: relationView.externalId,
      version: relationView.version,
    };

    while (true) {
      const response = await withDmsLeafRetry(
        `relation-query-batch:${relationView.externalId}`,
        () =>
          client.instances.list({
            instanceType: "node",
            sources: [{ source: { type: "view", ...viewRef } }],
            filter,
            limit,
            ...(cursor ? { cursor } : {}),
          })
      );

      if (!response.items?.length) break;

      for (const item of response.items) {
        const node = assertCDFNode(item);
        const props = mergeAllNodeViewProps(node, viewRef);
        allInstances.push({
          space: node.space,
          externalId: node.externalId,
          version: node.version ?? 1,
          properties: props,
        });
      }

      if (!response.nextCursor) break;
      cursor = response.nextCursor;
    }

    const queriedAssetKeys = new Set(assetRefs.map(assetKey));
    const assetKeyToInstances = new Map<string, DmsInstance[]>();

    for (const instance of allInstances) {
      const linkPropRaw = (instance.properties as Record<string, unknown> | undefined)?.[
        linkProperty
      ];
      const refs = Array.isArray(linkPropRaw)
        ? linkPropRaw
        : linkPropRaw != null
          ? [linkPropRaw]
          : [];
      for (const ref of refs) {
        if (ref && typeof ref === "object" && "externalId" in ref) {
          const r = ref as { space?: string; externalId: string };
          const matchedKey = resolveQueriedAssetKey(r, queriedAssetKeys);
          if (!matchedKey) continue;
          if (!assetKeyToInstances.has(matchedKey)) assetKeyToInstances.set(matchedKey, []);
          assetKeyToInstances.get(matchedKey)!.push(instance);
        }
      }
    }

    for (const a of assetRefs) {
      const key = assetKey(a);
      const raw = assetKeyToInstances.get(key) ?? [];
      resultMap.set(key, { instances: dedupeInstancesBySpaceExternalId(raw) });
    }

    return resultMap;
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const error: RelationQueryError = {
      message: `Error querying view ${relationView.externalId}: ${message}`,
      view: relationView.externalId,
      linkProperty,
    };
    for (const a of assetRefs) {
      resultMap.set(assetKey(a), { instances: [], error });
    }
    return resultMap;
  }
}

/**
 * Batch version of queryReverseRelations: fetches reverse direct relations for multiple
 * assets using containsAny, chunked at RELATION_REVERSE_CONTAINS_ANY_MAX refs per DMS call.
 *
 * Returns a Map keyed by "${assetRef.space}/${assetRef.externalId}" → RelationQueryResult.
 */
export async function queryReverseRelationsBatch(
  client: CogniteClient,
  assetRefs: AssetRef[],
  relationView: { space: string; externalId: string; version: string },
  linkProperty: string,
  limit = 1000
): Promise<Map<string, RelationQueryResult>> {
  const resultMap = new Map<string, RelationQueryResult>();
  if (!assetRefs.length) return resultMap;

  for (let i = 0; i < assetRefs.length; i += RELATION_REVERSE_CONTAINS_ANY_MAX) {
    await waitWhileNavigatorInteractionPaused();
    const chunk = assetRefs.slice(i, i + RELATION_REVERSE_CONTAINS_ANY_MAX);
    const chunkResult = await queryReverseRelationsBatchChunk(
      client,
      chunk,
      relationView,
      linkProperty,
      limit
    );
    for (const [key, value] of chunkResult) {
      resultMap.set(key, value);
    }
    if (isNavigatorInteractionPaused()) {
      break;
    }
  }

  return resultMap;
}
