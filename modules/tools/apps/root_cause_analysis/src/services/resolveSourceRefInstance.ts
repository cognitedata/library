/**
 * Resolve cdf-source-ref links against CDF when they are missing from the data retrieval cache.
 */

import type { CogniteClient } from '@cognite/sdk';

import type { RelatedAssetInstanceType } from '@/services/cdfViews';
import {
  type CdfSourceRefType,
  type RegistryCdfSourceRefType,
  type RelatedAssetSourceRefType,
  cdfSourceRefTypeToInstanceKind,
  isRelatedAssetSourceRefType,
  isRegistryCdfSourceRefType,
  sourceRefTypeToRelatedAssetInstanceType,
} from '@/services/dataRetrievalTypes';
import {
  type EnrichedInstance,
  fetchInstanceDetails,
  type InstanceKind,
} from '@/services/fetchInstanceDetails';
import { fetchRelatedInstancesWithView } from '@/services/fetchRelatedInstanceDetails';
import type { ResolvedAsset } from '@/types/asset';
import type { RelatedAssetRef } from '@/types/evidence';

export type { CdfSourceRefType } from '@/services/dataRetrievalTypes';
export {
  cdfSourceRefTypeToCacheKind,
  cdfSourceRefTypeToInstanceKind,
} from '@/services/dataRetrievalTypes';

export interface ParsedCdfSourceRef {
  type: CdfSourceRefType;
  space: string;
  externalId: string;
}

type RegistryParsedCdfSourceRef = ParsedCdfSourceRef & { type: RegistryCdfSourceRefType };
type RelatedAssetParsedCdfSourceRef = ParsedCdfSourceRef & { type: RelatedAssetSourceRefType };

function isRegistryParsedSourceRef(ref: ParsedCdfSourceRef): ref is RegistryParsedCdfSourceRef {
  return isRegistryCdfSourceRefType(ref.type);
}

function isRelatedAssetParsedSourceRef(
  ref: ParsedCdfSourceRef,
): ref is RelatedAssetParsedCdfSourceRef {
  return isRelatedAssetSourceRefType(ref.type);
}

export interface ResolvedRelatedAssetSourceRef {
  ref: RelatedAssetRef;
  resolvedType: RelatedAssetInstanceType;
}

export interface BatchResolveSourceRefsResult {
  registry: Map<string, EnrichedInstance>;
  relatedAssets: Map<string, ResolvedRelatedAssetSourceRef>;
}

export function sourceRefLookupKey(
  type: CdfSourceRefType,
  space: string,
  externalId: string,
): string {
  return `${type}:${space}:${externalId}`;
}

function instanceRefKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

function alternateRelatedAssetType(
  type: RelatedAssetInstanceType,
): RelatedAssetInstanceType {
  return type === 'asset' ? 'equipment' : 'asset';
}

function toResolvedRelatedAssetSourceRef(
  resolvedType: RelatedAssetInstanceType,
  asset: ResolvedAsset,
): ResolvedRelatedAssetSourceRef {
  return {
    resolvedType,
    ref: {
      space: asset.space,
      externalId: asset.externalId,
      type: resolvedType,
      name: asset.name,
      ...(asset.description ? { description: asset.description } : {}),
    },
  };
}

async function resolveRegistrySourceRefsBatch(
  client: CogniteClient,
  refs: readonly ParsedCdfSourceRef[],
): Promise<Map<string, EnrichedInstance>> {
  const results = new Map<string, EnrichedInstance>();
  const registryRefs = refs.filter(isRegistryParsedSourceRef);
  if (registryRefs.length === 0) return results;

  const refsByKind = new Map<InstanceKind, ParsedCdfSourceRef[]>();
  for (const ref of registryRefs) {
    const kind = cdfSourceRefTypeToInstanceKind(ref.type);
    const group = refsByKind.get(kind);
    if (group) group.push(ref);
    else refsByKind.set(kind, [ref]);
  }

  await Promise.all(
    [...refsByKind.entries()].map(async ([kind, groupRefs]) => {
      const enriched = await fetchInstanceDetails(
        client,
        groupRefs.map((ref) => ({ space: ref.space, externalId: ref.externalId })),
        kind,
      );
      const enrichedByKey = new Map(
        enriched.map((item) => [instanceRefKey(item.space, item.externalId), item]),
      );

      for (const ref of groupRefs) {
        const item = enrichedByKey.get(instanceRefKey(ref.space, ref.externalId));
        if (!item) continue;
        results.set(sourceRefLookupKey(ref.type, ref.space, ref.externalId), item);
      }
    }),
  );

  return results;
}

async function resolveRelatedAssetSourceRefsBatch(
  client: CogniteClient,
  refs: readonly ParsedCdfSourceRef[],
): Promise<Map<string, ResolvedRelatedAssetSourceRef>> {
  const results = new Map<string, ResolvedRelatedAssetSourceRef>();
  const assetRefs = refs.filter(isRelatedAssetParsedSourceRef);
  if (assetRefs.length === 0) return results;

  type PendingRef = {
    ref: ParsedCdfSourceRef;
    primaryType: RelatedAssetInstanceType;
    fallbackType: RelatedAssetInstanceType;
  };

  const pending: PendingRef[] = assetRefs.map((ref) => {
    const primaryType = sourceRefTypeToRelatedAssetInstanceType(ref.type);
    return {
      ref,
      primaryType,
      fallbackType: alternateRelatedAssetType(primaryType),
    };
  });

  const unresolved: PendingRef[] = [];

  const refsByPrimaryType = new Map<RelatedAssetInstanceType, PendingRef[]>();
  for (const entry of pending) {
    const group = refsByPrimaryType.get(entry.primaryType);
    if (group) group.push(entry);
    else refsByPrimaryType.set(entry.primaryType, [entry]);
  }

  await Promise.all(
    [...refsByPrimaryType.entries()].map(async ([primaryType, entries]) => {
      const fetched = await fetchRelatedInstancesWithView(
        client,
        entries.map((entry) => ({
          space: entry.ref.space,
          externalId: entry.ref.externalId,
        })),
        primaryType,
      );

      for (const entry of entries) {
        const asset = fetched.get(instanceRefKey(entry.ref.space, entry.ref.externalId));
        if (asset) {
          results.set(
            sourceRefLookupKey(entry.ref.type, entry.ref.space, entry.ref.externalId),
            toResolvedRelatedAssetSourceRef(primaryType, asset),
          );
        } else {
          unresolved.push(entry);
        }
      }
    }),
  );

  if (unresolved.length === 0) return results;

  const refsByFallbackType = new Map<RelatedAssetInstanceType, PendingRef[]>();
  for (const entry of unresolved) {
    const group = refsByFallbackType.get(entry.fallbackType);
    if (group) group.push(entry);
    else refsByFallbackType.set(entry.fallbackType, [entry]);
  }

  await Promise.all(
    [...refsByFallbackType.entries()].map(async ([fallbackType, entries]) => {
      const fetched = await fetchRelatedInstancesWithView(
        client,
        entries.map((entry) => ({
          space: entry.ref.space,
          externalId: entry.ref.externalId,
        })),
        fallbackType,
      );

      for (const entry of entries) {
        const asset = fetched.get(instanceRefKey(entry.ref.space, entry.ref.externalId));
        if (!asset) continue;
        results.set(
          sourceRefLookupKey(entry.ref.type, entry.ref.space, entry.ref.externalId),
          toResolvedRelatedAssetSourceRef(fallbackType, asset),
        );
      }
    }),
  );

  return results;
}

/** Resolve many cdf-source-ref targets with batched CDF retrieves grouped by view/kind. */
export async function resolveSourceRefsBatch(
  client: CogniteClient,
  refs: readonly ParsedCdfSourceRef[],
): Promise<BatchResolveSourceRefsResult> {
  if (refs.length === 0) {
    return { registry: new Map(), relatedAssets: new Map() };
  }

  const [registry, relatedAssets] = await Promise.all([
    resolveRegistrySourceRefsBatch(client, refs),
    resolveRelatedAssetSourceRefsBatch(client, refs),
  ]);

  return { registry, relatedAssets };
}

/** Resolve asset/equipment refs, trying the URL segment view then the alternate view. */
export async function resolveRelatedAssetSourceRef(
  client: CogniteClient,
  ref: ParsedCdfSourceRef,
): Promise<ResolvedRelatedAssetSourceRef | null> {
  if (!isRelatedAssetSourceRefType(ref.type)) {
    return null;
  }

  const { relatedAssets } = await resolveSourceRefsBatch(client, [ref]);
  return relatedAssets.get(sourceRefLookupKey(ref.type, ref.space, ref.externalId)) ?? null;
}

/** Verify a registry cdf-source-ref target exists in CDF and return enriched instance details. */
export async function resolveSourceRefByIds(
  client: CogniteClient,
  ref: ParsedCdfSourceRef,
): Promise<EnrichedInstance | null> {
  if (!isRegistryCdfSourceRefType(ref.type)) {
    return null;
  }

  const { registry } = await resolveSourceRefsBatch(client, [ref]);
  return registry.get(sourceRefLookupKey(ref.type, ref.space, ref.externalId)) ?? null;
}
