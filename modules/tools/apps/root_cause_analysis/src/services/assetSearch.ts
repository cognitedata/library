import type { CogniteClient, NodeOrEdge } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import { readViewNodeProperties } from "@/services/cdfInstanceQuery";
import {
	type AssetSearchViewConfig,
	getAssetSearchViews,
} from "@/services/cdfViews";
import { searchInstances } from "@/services/instancesSearch";
import type { AssetSummary } from "@/types/asset";
import {
	dedupeByKey,
	instanceKey,
	pickDisplayName,
	readTrimmedString,
} from "@/utils/cdfDirectRef";

function mapSearchItemToAsset(
	item: NodeOrEdge,
	config: AssetSearchViewConfig
): AssetSummary {
	const rawProps = readViewNodeProperties(item, config.view);
	const descriptionKey = config.descriptionProperty;
	const descriptionValue = descriptionKey
		? rawProps[descriptionKey]
		: undefined;
	const sourceIdProp = resolveAppConfig().viewMappings.asset?.sourceIdProperty;
	const sourceId = sourceIdProp
		? readTrimmedString(rawProps[sourceIdProp])
		: undefined;

	return {
		space: item.space,
		externalId: item.externalId,
		name:
			pickDisplayName(rawProps, config.displayNameProperties) ??
			item.externalId,
		description: typeof descriptionValue === "string" ? descriptionValue : "",
		...(sourceId ? { sourceId } : {}),
	};
}

export async function searchAssetsWithAnd(
	sdk: CogniteClient,
	query: string
): Promise<AssetSummary[]> {
	return searchAssetsWithOperator(sdk, query, "AND");
}

export async function searchAssetsWithOr(
	sdk: CogniteClient,
	query: string
): Promise<AssetSummary[]> {
	return searchAssetsWithOperator(sdk, query, "OR");
}

async function searchAssetsWithOperator(
	sdk: CogniteClient,
	query: string,
	operator: "AND" | "OR"
): Promise<AssetSummary[]> {
	const searchViews = getAssetSearchViews();
	const limit = resolveAppConfig().limits.intakeAssetResultLimit;
	const responses = await Promise.all(
		searchViews.map((config) =>
			searchInstances(sdk, {
				view: config.view,
				query,
				operator,
				limit,
				...(config.searchProperties
					? { properties: [...config.searchProperties] }
					: {}),
			})
		)
	);

	const mapped: AssetSummary[] = [];
	for (let i = 0; i < responses.length; i++) {
		const config = searchViews[i];
		if (!config) continue;

		for (const item of responses[i]?.items ?? []) {
			mapped.push(mapSearchItemToAsset(item, config));
		}
	}

	return dedupeByKey(mapped, instanceKey);
}
