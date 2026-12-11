import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import type { RelatedAssetInstanceType } from "@/services/cdfViews";
import {
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	type InstanceRef,
	type ParsedEvidence,
	type ParsedEvidenceRefs,
} from "@/services/dataRetrievalTypes";
import {
	enrichedToInstanceRef,
	fetchInstanceDetails,
	type InstanceKind,
} from "@/services/fetchInstanceDetails";
import { fetchRelatedInstancesWithView } from "@/services/fetchRelatedInstanceDetails";
import { chunk } from "@/shared/utils/chunk";
import type { ResolvedAsset } from "@/types/asset";
import type { RelatedAssetRef } from "@/types/evidence";
import { instanceKey } from "@/utils/cdfDirectRef";

async function enrichRefList(
	sdk: CogniteClient,
	refs: InstanceRef[],
	kind: InstanceKind
): Promise<InstanceRef[]> {
	if (refs.length === 0) return refs;

	const enriched = await fetchInstanceDetails(sdk, refs, kind);

	if (kind === "file") {
		// Files need category resolution (in fetchInstanceDetails) and mimeType description fallback.
		return enriched.map((item) => {
			const ref = enrichedToInstanceRef(item);
			const mimeType =
				typeof item.properties.mimeType === "string"
					? item.properties.mimeType
					: undefined;
			return {
				...ref,
				...(!ref.description && mimeType ? { description: mimeType } : {}),
			};
		});
	}

	const byKey = new Map(enriched.map((item) => [instanceKey(item), item]));
	return refs.map((ref) => {
		const item = byKey.get(instanceKey(ref));
		return item ? enrichedToInstanceRef(item) : ref;
	});
}

async function enrichParsedRefs(
	sdk: CogniteClient,
	evidence: ParsedEvidenceRefs
): Promise<ParsedEvidenceRefs> {
	const entries = await Promise.all(
		DATA_RETRIEVAL_REF_RESOURCE_DEFS.map(async (def) => {
			const enriched = await enrichRefList(
				sdk,
				evidence[def.id],
				def.instanceKind
			);
			return [def.id, enriched] as const;
		})
	);

	const enrichedRefs = {} as ParsedEvidenceRefs;
	for (const [id, refs] of entries) {
		enrichedRefs[id] = refs;
	}
	return enrichedRefs;
}

async function enrichRelatedAssetRefs(
	sdk: CogniteClient,
	relatedAssets: RelatedAssetRef[]
): Promise<RelatedAssetRef[]> {
	if (relatedAssets.length === 0) return relatedAssets;

	const refsByType = new Map<RelatedAssetInstanceType, RelatedAssetRef[]>();
	for (const ref of relatedAssets) {
		const group = refsByType.get(ref.type);
		if (group) group.push(ref);
		else refsByType.set(ref.type, [ref]);
	}

	const detailsByKey = new Map<string, ResolvedAsset>();
	const batchSize = resolveAppConfig().limits.instanceRetrieveBatchSize;
	for (const [type, refs] of refsByType) {
		await Promise.all(
			chunk(refs, batchSize).map(async (batch) => {
				try {
					const retrieved = await fetchRelatedInstancesWithView(
						sdk,
						batch,
						type
					);
					for (const [key, value] of retrieved) {
						detailsByKey.set(key, value);
					}
				} catch (error: unknown) {
					console.error("Failed to retrieve evidence metadata batch", {
						type,
						batchSize: batch.length,
						error,
					});
				}
			})
		);
	}

	return relatedAssets.map((ref) => {
		const retrieved = detailsByKey.get(instanceKey(ref));
		const name = ref.name ?? retrieved?.name ?? ref.externalId;
		const description =
			ref.description ?? (retrieved?.description || undefined);
		return {
			...ref,
			name,
			...(description ? { description } : {}),
		};
	});
}

/** Attach Cognite view metadata to agent evidence refs. */
export async function enrichEvidence(
	sdk: CogniteClient,
	evidence: ParsedEvidence
): Promise<ParsedEvidence> {
	const [enrichedRefs, assets] = await Promise.all([
		enrichParsedRefs(sdk, evidence),
		enrichRelatedAssetRefs(sdk, evidence.assets),
	]);

	return { ...enrichedRefs, assets };
}
