/**
 * Resolve CogniteFileCategory metadata for enriched file instances.
 */

import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import {
	readViewNodeProperties,
	retrieveNodes,
} from "@/services/cdfInstanceQuery";
import { getFileCategoryView } from "@/services/cdfViews";
import type { EnrichedInstance } from "@/services/fetchInstanceDetails";
import {
	dedupeByKey,
	instanceKey,
	parseInstanceDirectRef,
	pickDisplayName,
	readTrimmedString,
} from "@/utils/cdfDirectRef";

/** File category metadata for canvas grouping. */
export interface FileCategoryInfo {
	space: string;
	externalId: string;
	code?: string;
	name?: string;
}

type NodeProperties = Record<string, Record<string, Record<string, unknown>>>;

/** Merge scalar props from every view block on a DMS node (matches Python retrieval). */
export function mergeNodeViewProperties(
	properties: NodeProperties | undefined
): Record<string, unknown> {
	const merged: Record<string, unknown> = {};
	if (!properties) return merged;

	for (const spaceBlock of Object.values(properties)) {
		if (!spaceBlock || typeof spaceBlock !== "object") continue;
		for (const viewProps of Object.values(spaceBlock)) {
			if (!viewProps || typeof viewProps !== "object") continue;
			Object.assign(merged, viewProps);
		}
	}

	return merged;
}

export function extractFileCategoryRef(
	properties: NodeProperties | undefined
): { space: string; externalId: string } | null {
	const categoryProperty =
		resolveAppConfig().viewMappings.file?.categoryProperty;
	if (!categoryProperty) return null;
	const merged = mergeNodeViewProperties(properties);
	return parseInstanceDirectRef(merged[categoryProperty]);
}

export function normalizeCategoryCode(value: unknown): string | undefined {
	if (value == null || typeof value === "boolean") return undefined;
	if (typeof value === "number") {
		return Number.isInteger(value) ? String(value) : String(value);
	}
	return readTrimmedString(value);
}

async function retrieveFileCategoriesByIds(
	client: CogniteClient,
	refs: Array<{ space: string; externalId: string }>
): Promise<Map<string, FileCategoryInfo>> {
	const byKey = new Map<string, FileCategoryInfo>();
	if (refs.length === 0) return byKey;

	const categoryView = getFileCategoryView();
	const mapping = resolveAppConfig().viewMappings.fileCategory;
	const codeProperty = mapping?.categoryCodeProperty;
	const nameProperties = mapping?.categoryNameProperties ?? [];
	const nodes = await retrieveNodes(client, [{ source: categoryView }], refs);

	for (const node of nodes) {
		const props = readViewNodeProperties(node, categoryView);
		const code = codeProperty
			? normalizeCategoryCode(props[codeProperty])
			: undefined;
		const name = pickDisplayName(props, nameProperties);
		const info: FileCategoryInfo = {
			space: node.space,
			externalId: node.externalId,
			...(code ? { code } : {}),
			...(name ? { name } : {}),
		};
		byKey.set(instanceKey(node), info);
	}

	return byKey;
}

/**
 * Attach resolved {@link FileCategoryInfo} to file {@link EnrichedInstance}s.
 */
export async function enrichInstancesWithFileCategories(
	client: CogniteClient,
	instances: EnrichedInstance[],
	categoryRefByInstanceKey: Map<string, { space: string; externalId: string }>
): Promise<EnrichedInstance[]> {
	if (instances.length === 0 || categoryRefByInstanceKey.size === 0) {
		return instances;
	}

	const uniqueCategoryRefs = dedupeByKey(
		[...categoryRefByInstanceKey.values()],
		instanceKey
	);

	const categoriesByKey = await retrieveFileCategoriesByIds(
		client,
		uniqueCategoryRefs
	);

	return instances.map((instance) => {
		const categoryRef = categoryRefByInstanceKey.get(instanceKey(instance));
		if (!categoryRef) return instance;

		const resolved = categoriesByKey.get(instanceKey(categoryRef)) ?? {
			space: categoryRef.space,
			externalId: categoryRef.externalId,
		};

		return { ...instance, fileCategory: resolved };
	});
}
