import type { CogniteClient, FilterDefinition } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";

import type { CdfViewDefinition } from "@/services/cdfViews";
import { searchInstances } from "@/services/instancesSearch";
import {
	getViewPropertyKey,
	toDmsViewSource,
	type ViewRef,
} from "@/services/views";
import { chunk } from "@/shared/utils/chunk";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	dedupeByKey,
	type InstanceDirectRef,
	instanceKey,
} from "@/utils/cdfDirectRef";

export interface CdfListNode {
	externalId: string;
	space: string;
	instanceType: "node" | "edge";
	properties?: Record<string, Record<string, Record<string, unknown>>>;
}

function nodeExternalIdPrefixFilter(query: string): FilterDefinition {
	return { prefix: { property: ["node", "externalId"], value: query } };
}

function viewPropertyPrefixFilter(
	viewSpace: string,
	viewKey: string,
	property: string,
	query: string
): FilterDefinition {
	return { prefix: { property: [viewSpace, viewKey, property], value: query } };
}

async function searchViewNodes(
	client: CogniteClient,
	view: Pick<CdfViewDefinition, "type" | "space" | "externalId" | "version">,
	options: { filter?: FilterDefinition; limit: number }
): Promise<CdfListNode[]> {
	const response = await searchInstances(client, {
		view: toDmsViewSource(view),
		instanceType: "node",
		filter: options.filter,
		limit: options.limit,
	});

	return (response.items ?? []) as CdfListNode[];
}

export async function retrieveNodes(
	client: CogniteClient,
	sources: ReadonlyArray<{ source: ViewRef }>,
	refs: readonly InstanceDirectRef[]
): Promise<CdfListNode[]> {
	if (refs.length === 0) return [];

	const dmsSources = sources.map(({ source }) => ({
		source: toDmsViewSource(source),
	}));
	const batches = chunk(
		[...refs],
		resolveAppConfig().limits.instanceRetrieveBatchSize
	);

	const batchResults = await Promise.all(
		batches.map((batch) =>
			cdfTaskRunner.schedule(() =>
				client.instances.retrieve({
					items: batch.map((ref) => ({
						instanceType: "node" as const,
						space: ref.space,
						externalId: ref.externalId,
					})),
					sources: dmsSources,
				})
			)
		)
	);

	const byKey = new Map<string, CdfListNode>();
	for (const response of batchResults) {
		for (const item of response.items) {
			byKey.set(instanceKey(item), item as CdfListNode);
		}
	}

	const ordered: CdfListNode[] = [];
	for (const ref of refs) {
		const node = byKey.get(instanceKey(ref));
		if (node) ordered.push(node);
	}
	return ordered;
}

export async function searchNodesByExternalIdPrefix(
	client: CogniteClient,
	view: Pick<CdfViewDefinition, "type" | "space" | "externalId" | "version">,
	query: string,
	limit: number
): Promise<CdfListNode[]> {
	return searchViewNodes(client, view, {
		filter: nodeExternalIdPrefixFilter(query),
		limit,
	});
}

export async function searchNodesByViewPropertyPrefix(
	client: CogniteClient,
	view: Pick<CdfViewDefinition, "type" | "space" | "externalId" | "version">,
	property: string,
	query: string,
	limit: number
): Promise<CdfListNode[]> {
	const viewKey = getViewPropertyKey(view);
	return searchViewNodes(client, view, {
		filter: viewPropertyPrefixFilter(view.space, viewKey, property, query),
		limit,
	});
}

export function readViewNodeProperties(
	node: {
		properties?: Record<string, Record<string, Record<string, unknown>>>;
	},
	view: Pick<CdfViewDefinition, "space" | "externalId" | "version">
): Record<string, unknown> {
	const viewKey = getViewPropertyKey({ type: "view", ...view });
	return node.properties?.[view.space]?.[viewKey] ?? {};
}

export function dedupeNodesByRef(nodes: CdfListNode[]): CdfListNode[] {
	return dedupeByKey(nodes, instanceKey);
}
