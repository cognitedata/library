import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import {
	readViewNodeProperties,
	retrieveNodes,
} from "@/services/cdfInstanceQuery";
import {
	getRelatedAssetView,
	type RelatedAssetInstanceType,
} from "@/services/cdfViews";
import type { ViewRef } from "@/services/views";
import type { ResolvedAsset } from "@/types/asset";
import type { RelatedAssetRef } from "@/types/evidence";
import { extractScalarProperties } from "@/utils/assetProperties";
import {
	type InstanceDirectRef,
	instanceKey,
	pickDisplayName,
} from "@/utils/cdfDirectRef";

function resolvedAssetFromNode(
	item: {
		space: string;
		externalId: string;
		properties?: Record<string, Record<string, Record<string, unknown>>>;
	},
	view: ViewRef & { entityLabel: string },
	type: RelatedAssetInstanceType,
	fallbackExternalId: string
): ResolvedAsset {
	const rawProps = readViewNodeProperties(item, view);
	const mapping = resolveAppConfig().viewMappings[type];
	const nameProperties = mapping?.nameProperties ?? [];
	const descriptionProperty = mapping?.descriptionProperty;
	const descriptionValue = descriptionProperty
		? rawProps[descriptionProperty]
		: undefined;

	const name = pickDisplayName(rawProps, nameProperties) ?? fallbackExternalId;
	const description =
		typeof descriptionValue === "string" ? descriptionValue : "";

	return {
		space: item.space,
		externalId: item.externalId,
		name,
		description,
		properties: extractScalarProperties(rawProps),
	};
}

/** Batch-resolve related asset/equipment nodes for a single view type. */
export async function fetchRelatedInstancesWithView(
	sdk: CogniteClient,
	refs: readonly InstanceDirectRef[],
	type: RelatedAssetInstanceType
): Promise<Map<string, ResolvedAsset>> {
	const byKey = new Map<string, ResolvedAsset>();
	if (refs.length === 0) return byKey;

	const view = getRelatedAssetView(type);
	const nodes = await retrieveNodes(sdk, [{ source: view }], refs);

	for (const item of nodes) {
		byKey.set(
			instanceKey(item),
			resolvedAssetFromNode(item, view, type, item.externalId)
		);
	}

	return byKey;
}

export async function fetchRelatedInstanceDetails(
	sdk: CogniteClient,
	ref: RelatedAssetRef
): Promise<ResolvedAsset> {
	const view = getRelatedAssetView(ref.type);
	const byKey = await fetchRelatedInstancesWithView(sdk, [ref], ref.type);
	const resolved = byKey.get(instanceKey(ref));
	if (!resolved) {
		throw new Error(
			`${view.entityLabel} not found: ${ref.space}/${ref.externalId}`
		);
	}
	return resolved;
}
