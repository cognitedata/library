import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import {
	readViewNodeProperties,
	retrieveNodes,
} from "@/services/cdfInstanceQuery";
import {
	getCogniteFileView,
	getFileView,
	type InstanceKind,
	resolveViewForInstanceKind,
} from "@/services/cdfViews";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { FileCategoryInfo } from "@/services/fileCategory";
import {
	enrichInstancesWithFileCategories,
	extractFileCategoryRef,
} from "@/services/fileCategory";
import type { ViewRef } from "@/services/views";
import { extractScalarProperties } from "@/utils/assetProperties";
import {
	dedupeByKey,
	type InstanceDirectRef,
	instanceKey,
	parseInstanceDirectRef,
	pickDisplayName,
} from "@/utils/cdfDirectRef";

export type { InstanceKind } from "@/services/cdfViews";

export interface EnrichedInstance extends InstanceRef {
	properties: Record<string, unknown>;
	/**
	 * Sample point that triggered fetch of this LIMS result.
	 * Not set by fetchInstanceDetails — must be assigned when merging limsResults
	 * after a sample point is added (see SPEC.md §9.6).
	 */
	sourceSamplePoint?: InstanceRef;
	linkedAssetRefs?: InstanceDirectRef[];
	fileCategory?: FileCategoryInfo;
	sourceCreatedTime?: string;
}

interface RetrievedItem {
	space: string;
	externalId: string;
	name?: string | null;
	description?: string | null;
	[key: string]: unknown;
}

function connectionItems(value: unknown): unknown[] {
	if (Array.isArray(value)) return value;
	if (value != null && typeof value === "object") {
		const items = (value as Record<string, unknown>).items;
		if (Array.isArray(items)) return items;
		return [value];
	}
	return [];
}

function getAllConfiguredAssetRelationProperties(): string[] {
	const { viewMappings } = resolveAppConfig();
	const props = new Set<string>();
	for (const mapping of Object.values(viewMappings)) {
		for (const relation of mapping?.assetRelations ?? []) {
			props.add(relation.property);
		}
	}
	return [...props];
}

export function extractLinkedAssetRefs(
	raw: Record<string, unknown>,
	relationProperties?: readonly string[]
): InstanceDirectRef[] {
	const props = relationProperties ?? getAllConfiguredAssetRelationProperties();
	const candidates = props.flatMap((prop) => connectionItems(raw[prop]));

	const parsed = candidates
		.map(parseInstanceDirectRef)
		.filter((ref): ref is InstanceDirectRef => ref !== null);
	return dedupeByKey(parsed, instanceKey);
}

function retrievedItemFromNode(
	node: {
		externalId: string;
		space: string;
		properties?: Record<string, Record<string, Record<string, unknown>>>;
	},
	view: ViewRef,
	kind: InstanceKind
): RetrievedItem {
	const props = readViewNodeProperties(node, view);
	const mapping = resolveAppConfig().viewMappings[kind];
	const nameProperties = mapping?.nameProperties ?? [];
	const descriptionProperty = mapping?.descriptionProperty;
	const descriptionValue = descriptionProperty
		? props[descriptionProperty]
		: undefined;

	return {
		...props,
		externalId: node.externalId,
		space: node.space,
		name: pickDisplayName(props, nameProperties) ?? null,
		description: typeof descriptionValue === "string" ? descriptionValue : null,
	};
}

async function retrieveManyWithView(
	client: CogniteClient,
	view: ViewRef,
	refs: InstanceRef[],
	kind: InstanceKind
): Promise<Map<string, RetrievedItem>> {
	const byKey = new Map<string, RetrievedItem>();
	if (refs.length === 0) return byKey;

	const nodes = await retrieveNodes(client, [{ source: view }], refs);
	for (const node of nodes) {
		const retrieved = retrievedItemFromNode(node, view, kind);
		byKey.set(instanceKey(retrieved), retrieved);
	}

	return byKey;
}

type RetrievedFileNode = {
	item: RetrievedItem;
	categoryRef: InstanceDirectRef | null;
};

async function retrieveManyFiles(
	client: CogniteClient,
	refs: InstanceRef[]
): Promise<Map<string, RetrievedFileNode>> {
	const byKey = new Map<string, RetrievedFileNode>();
	if (refs.length === 0) return byKey;

	const fileView = getFileView();
	const nodes = await retrieveNodes(
		client,
		[{ source: fileView }, { source: getCogniteFileView() }],
		refs
	);

	for (const node of nodes) {
		const retrieved = retrievedItemFromNode(node, fileView, "file");
		byKey.set(instanceKey(retrieved), {
			item: retrieved,
			categoryRef: extractFileCategoryRef(node.properties),
		});
	}

	return byKey;
}

function formatTimestamp(value: unknown): string | undefined {
	if (typeof value === "string" && value.trim()) return value;
	if (typeof value === "number" && Number.isFinite(value)) {
		return new Date(value).toISOString();
	}
	return undefined;
}

function toEnrichedInstance(
	item: RetrievedItem,
	fallback: InstanceRef,
	kind: InstanceKind
): EnrichedInstance {
	const { externalId, space, name, description, ...rest } = item;
	const mapping = resolveAppConfig().viewMappings[kind];
	const relationProps = mapping?.assetRelations?.map((rel) => rel.property);
	const linkedAssetRefs = extractLinkedAssetRefs(rest, relationProps);
	const properties = extractScalarProperties(rest);

	const timelineDateProperties = mapping?.timelineDateProperties ?? [];
	let sourceCreatedTime: string | undefined;
	for (const prop of timelineDateProperties) {
		const formatted = formatTimestamp(rest[prop]);
		if (formatted) {
			sourceCreatedTime = formatted;
			break;
		}
	}

	return {
		space,
		externalId,
		name: name ?? fallback.name ?? externalId,
		description: description ?? fallback.description ?? undefined,
		properties,
		...(linkedAssetRefs.length > 0 ? { linkedAssetRefs } : {}),
		...(sourceCreatedTime ? { sourceCreatedTime } : {}),
	};
}

export async function fetchInstanceDetails(
	client: CogniteClient,
	refs: InstanceRef[],
	kind: InstanceKind
): Promise<EnrichedInstance[]> {
	if (refs.length === 0) return [];

	const validRefs: InstanceRef[] = [];
	for (const ref of refs) {
		if (!ref.space.trim()) {
			console.warn(
				`[fetchInstanceDetails] skipping retrieve for ${ref.externalId}: missing instance space`
			);
			continue;
		}
		validRefs.push(ref);
	}

	if (kind === "file") {
		const retrievedByKey = await retrieveManyFiles(client, validRefs);
		const results: EnrichedInstance[] = [];
		const categoryRefByInstanceKey = new Map<string, InstanceDirectRef>();

		for (const ref of refs) {
			if (!ref.space.trim()) continue;
			const key = instanceKey(ref);
			const retrieved = retrievedByKey.get(key);
			if (!retrieved) continue;
			const enriched = toEnrichedInstance(retrieved.item, ref, "file");
			results.push(enriched);
			if (retrieved.categoryRef) {
				categoryRefByInstanceKey.set(key, retrieved.categoryRef);
			}
		}

		return enrichInstancesWithFileCategories(
			client,
			results,
			categoryRefByInstanceKey
		);
	}

	const retrievedByKey = await retrieveManyWithView(
		client,
		resolveViewForInstanceKind(kind),
		validRefs,
		kind
	);
	const results: EnrichedInstance[] = [];
	for (const ref of refs) {
		if (!ref.space.trim()) continue;
		const item = retrievedByKey.get(instanceKey(ref));
		if (!item) continue;
		results.push(toEnrichedInstance(item, ref, kind));
	}

	return results;
}

export function enrichedToInstanceRef(instance: EnrichedInstance): InstanceRef {
	return {
		space: instance.space,
		externalId: instance.externalId,
		...(instance.name ? { name: instance.name } : {}),
		...(instance.description ? { description: instance.description } : {}),
		...(instance.fileCategory ? { fileCategory: instance.fileCategory } : {}),
	};
}
