/**
 * Resolve cdf-source-ref links against CDF when they are missing from the data retrieval cache.
 */

import type { CogniteClient } from "@cognite/sdk";

import type { RelatedAssetInstanceType } from "@/services/cdfViews";
import {
	type CdfSourceRefType,
	cdfSourceRefTypeToInstanceKind,
	isRegistryCdfSourceRefType,
	isRelatedAssetSourceRefType,
	type RegistryCdfSourceRefType,
	type RelatedAssetSourceRefType,
	sourceRefTypeToRelatedAssetInstanceType,
} from "@/services/dataRetrievalTypes";
import {
	type EnrichedInstance,
	fetchInstanceDetails,
	type InstanceKind,
} from "@/services/fetchInstanceDetails";
import { fetchRelatedInstancesWithView } from "@/services/fetchRelatedInstanceDetails";
import type { ResolvedAsset } from "@/types/asset";
import type { RelatedAssetRef } from "@/types/evidence";
import { instanceKey } from "@/utils/cdfDirectRef";

export type { CdfSourceRefType } from "@/services/dataRetrievalTypes";

export interface ParsedCdfSourceRef {
	type: CdfSourceRefType;
	space: string;
	externalId: string;
}

type RegistryParsedCdfSourceRef = ParsedCdfSourceRef & {
	type: RegistryCdfSourceRefType;
};
type RelatedAssetParsedCdfSourceRef = ParsedCdfSourceRef & {
	type: RelatedAssetSourceRefType;
};

function isRegistryParsedSourceRef(
	ref: ParsedCdfSourceRef
): ref is RegistryParsedCdfSourceRef {
	return isRegistryCdfSourceRefType(ref.type);
}

function isRelatedAssetParsedSourceRef(
	ref: ParsedCdfSourceRef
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
	externalId: string
): string {
	return `${type}:${space}:${externalId}`;
}

function groupBy<T, K>(
	items: readonly T[],
	keyFn: (item: T) => K
): Map<K, T[]> {
	const groups = new Map<K, T[]>();
	for (const item of items) {
		const key = keyFn(item);
		const group = groups.get(key);
		if (group) group.push(item);
		else groups.set(key, [item]);
	}
	return groups;
}

function alternateRelatedAssetType(
	type: RelatedAssetInstanceType
): RelatedAssetInstanceType {
	return type === "asset" ? "equipment" : "asset";
}

function toResolvedRelatedAssetSourceRef(
	resolvedType: RelatedAssetInstanceType,
	asset: ResolvedAsset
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
	refs: readonly ParsedCdfSourceRef[]
): Promise<Map<string, EnrichedInstance>> {
	const results = new Map<string, EnrichedInstance>();
	const registryRefs = refs.filter(isRegistryParsedSourceRef);
	if (registryRefs.length === 0) return results;

	const refsByKind = groupBy<RegistryParsedCdfSourceRef, InstanceKind>(
		registryRefs,
		(ref) => cdfSourceRefTypeToInstanceKind(ref.type)
	);

	await Promise.all(
		[...refsByKind.entries()].map(async ([kind, groupRefs]) => {
			const enriched = await fetchInstanceDetails(
				client,
				groupRefs.map((ref) => ({
					space: ref.space,
					externalId: ref.externalId,
				})),
				kind
			);
			const enrichedByKey = new Map(
				enriched.map((item) => [instanceKey(item), item])
			);

			for (const ref of groupRefs) {
				const item = enrichedByKey.get(instanceKey(ref));
				if (!item) continue;
				results.set(
					sourceRefLookupKey(ref.type, ref.space, ref.externalId),
					item
				);
			}
		})
	);

	return results;
}

async function resolveRelatedAssetSourceRefsBatch(
	client: CogniteClient,
	refs: readonly ParsedCdfSourceRef[]
): Promise<Map<string, ResolvedRelatedAssetSourceRef>> {
	const results = new Map<string, ResolvedRelatedAssetSourceRef>();
	const assetRefs = refs.filter(isRelatedAssetParsedSourceRef);
	if (assetRefs.length === 0) return results;

	type PendingRef = {
		ref: ParsedCdfSourceRef;
		primaryType: RelatedAssetInstanceType;
		fallbackType: RelatedAssetInstanceType;
	};

	const fetchByType = async (
		entries: readonly PendingRef[],
		getType: (entry: PendingRef) => RelatedAssetInstanceType
	): Promise<PendingRef[]> => {
		const unresolved: PendingRef[] = [];
		const grouped = groupBy(entries, getType);

		await Promise.all(
			[...grouped.entries()].map(async ([instanceType, groupEntries]) => {
				const fetched = await fetchRelatedInstancesWithView(
					client,
					groupEntries.map((entry) => ({
						space: entry.ref.space,
						externalId: entry.ref.externalId,
					})),
					instanceType
				);

				for (const entry of groupEntries) {
					const asset = fetched.get(instanceKey(entry.ref));
					if (asset) {
						results.set(
							sourceRefLookupKey(
								entry.ref.type,
								entry.ref.space,
								entry.ref.externalId
							),
							toResolvedRelatedAssetSourceRef(instanceType, asset)
						);
					} else {
						unresolved.push(entry);
					}
				}
			})
		);

		return unresolved;
	};

	const pending: PendingRef[] = assetRefs.map((ref) => {
		const primaryType = sourceRefTypeToRelatedAssetInstanceType(ref.type);
		return {
			ref,
			primaryType,
			fallbackType: alternateRelatedAssetType(primaryType),
		};
	});

	const unresolved = await fetchByType(pending, (entry) => entry.primaryType);
	if (unresolved.length > 0) {
		await fetchByType(unresolved, (entry) => entry.fallbackType);
	}

	return results;
}

/** Resolve many cdf-source-ref targets with batched CDF retrieves grouped by view/kind. */
export async function resolveSourceRefsBatch(
	client: CogniteClient,
	refs: readonly ParsedCdfSourceRef[]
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
