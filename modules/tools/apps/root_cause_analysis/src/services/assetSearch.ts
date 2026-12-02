import type { CogniteClient, NodeOrEdge } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import {
	type CdfListNode,
	dedupeNodesByRef,
	readViewNodeProperties,
	searchNodesByExternalIdPrefix,
	searchNodesByViewPropertyPrefix,
} from "@/services/cdfInstanceQuery";
import {
	type AssetSearchViewConfig,
	getAssetSearchViews,
} from "@/services/cdfViews";
import { searchInstances } from "@/services/instancesSearch";
import { getViewPropertyKey } from "@/services/views";
import type { AssetSummary } from "@/types/asset";

function resolveDisplayName(
	rawProps: Record<string, unknown>,
	config: AssetSearchViewConfig,
	externalId: string
): string {
	for (const key of config.displayNameProperties) {
		const value = rawProps[key];
		if (typeof value === "string" && value.trim()) return value;
		if (Array.isArray(value)) {
			const firstAlias = value.find(
				(entry) => typeof entry === "string" && entry.trim()
			);
			if (typeof firstAlias === "string") return firstAlias;
		}
	}
	return externalId;
}

function mapAssetSummary(
	space: string,
	externalId: string,
	rawProps: Record<string, unknown>,
	config: AssetSearchViewConfig
): AssetSummary {
	const descriptionKey = config.descriptionProperty;
	const descriptionValue = descriptionKey
		? rawProps[descriptionKey]
		: undefined;
	const sourceIdValue = rawProps.sourceId;

	return {
		space,
		externalId,
		name: resolveDisplayName(rawProps, config, externalId),
		description: String(
			typeof descriptionValue === "string" ? descriptionValue : ""
		),
		...(typeof sourceIdValue === "string" && sourceIdValue.trim()
			? { sourceId: sourceIdValue.trim() }
			: {}),
	};
}

export function mapNodeToAsset(
	node: CdfListNode,
	config: AssetSearchViewConfig
): AssetSummary {
	return mapAssetSummary(
		node.space,
		node.externalId,
		readViewNodeProperties(node, config.view),
		config
	);
}

export function mapSearchItemToAsset(
	item: NodeOrEdge,
	config: AssetSearchViewConfig
): AssetSummary {
	const viewKey = getViewPropertyKey(config.view);
	const rawProps = item.properties?.[config.view.space]?.[viewKey] ?? {};
	return mapAssetSummary(item.space, item.externalId, rawProps, config);
}

/**
 * Prefix autocomplete for asset intake.
 * Add views to getAssetSearchViews to include more asset-like types.
 */
export async function searchAssetsByPrefix(
	sdk: CogniteClient,
	query: string,
	limit = resolveAppConfig().limits.assetPrefixSearchLimit
): Promise<AssetSummary[]> {
	const perLegLimit = Math.max(limit, 1);
	const responses = await Promise.all(
		getAssetSearchViews().flatMap((config) => [
			searchNodesByExternalIdPrefix(sdk, config.view, query, perLegLimit).then(
				(nodes) => ({
					config,
					nodes,
				})
			),
			searchNodesByViewPropertyPrefix(
				sdk,
				config.view,
				"name",
				query,
				perLegLimit
			).then((nodes) => ({
				config,
				nodes,
			})),
		])
	);

	const seen = new Set<string>();
	const results: AssetSummary[] = [];

	for (const { config, nodes } of responses) {
		for (const node of dedupeNodesByRef(nodes)) {
			const key = `${node.space}:${node.externalId}`;
			if (seen.has(key)) continue;
			seen.add(key);
			results.push(mapNodeToAsset(node, config));
			if (results.length >= limit) return results;
		}
	}

	return results;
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
	const responses = await Promise.all(
		searchViews.map((config) =>
			searchInstances(sdk, {
				view: config.view,
				query,
				operator,
				limit: 20,
				...(config.searchProperties
					? { properties: [...config.searchProperties] }
					: {}),
			})
		)
	);

	const seen = new Set<string>();
	const results: AssetSummary[] = [];

	for (let i = 0; i < responses.length; i++) {
		const config = searchViews[i];
		if (!config) continue;

		for (const item of responses[i]?.items ?? []) {
			const key = `${item.space}:${item.externalId}`;
			if (seen.has(key)) continue;
			seen.add(key);
			results.push(mapSearchItemToAsset(item, config));
		}
	}

	return results;
}
