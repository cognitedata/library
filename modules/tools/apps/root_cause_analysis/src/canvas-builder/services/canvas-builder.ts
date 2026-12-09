/**
 * Canvas Builder Service
 * Create, update, and validate CDF industrial canvases
 */

import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import { getViewPropertyKey, type ViewRef } from "@/services/views";
import { chunk } from "@/shared/utils/chunk";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { buildCanvasFusionUrl } from "@/utils/fusionUrl";
import { getCanvasConfig, getCanvasViewId } from "../config";
import type { CanvasConfig, CanvasItem, CanvasSummary } from "../types";
import {
	buildFiltersContextFromPlacements,
	mergeCanvasContext,
} from "../utils/canvas-context";
import {
	type CanvasDmsInstance,
	type CanvasDmsInstanceRef,
	toDeleteItems,
	toUpsertItems,
} from "../utils/canvas-dms-write";
import { buildCanvasNodesAndEdges } from "../utils/canvas-helpers";
import {
	ensureRcaSolutionTag,
	rcaSolutionTagInstanceRef,
	readSolutionTagsFromRootProperties,
	type SolutionTagInstanceRef,
} from "../utils/canvas-solution-tags";
import { resolveCanvasUserId } from "../utils/canvas-user";

function extractInstanceProperties(
	node: { properties?: unknown },
	viewId: ViewRef
): Record<string, unknown> {
	const properties = node.properties;
	if (!properties || typeof properties !== "object") return {};

	const propsObj = properties as Record<string, unknown>;
	const viewKey = getViewPropertyKey(viewId);

	const spaceProps = propsObj[viewId.space];
	if (spaceProps && typeof spaceProps === "object") {
		const spacePropsObj = spaceProps as Record<string, unknown>;
		const props = spacePropsObj[viewKey];
		if (props && typeof props === "object") {
			return props as Record<string, unknown>;
		}
	}

	const props = propsObj[viewKey];
	if (props && typeof props === "object") {
		return props as Record<string, unknown>;
	}

	return {};
}

function canvasViewPropertyPath(property: string): string[] {
	const viewId = getCanvasViewId();
	return [viewId.space, getViewPropertyKey(viewId), property];
}

/** Container/view externalId path used by canvas-sdk list filters (no version suffix). */
function canvasContainerPropertyPath(property: string): string[] {
	const viewId = getCanvasViewId();
	return [viewId.space, viewId.externalId, property];
}

function canvasNamePropertyPath(): string[] {
	return canvasViewPropertyPath("name");
}

/** Prefix variant: all primary roots whose display name starts with `prefix`. */
function primaryCanvasRootsPrefixFilter(prefix: string) {
	return {
		and: [
			{
				prefix: {
					property: canvasNamePropertyPath(),
					value: prefix,
				},
			},
			{
				not: {
					exists: {
						property: canvasContainerPropertyPath("sourceCanvasId"),
					},
				},
			},
		],
	};
}

function extractCanvasName(node: { properties?: unknown }): string | undefined {
	const props = extractInstanceProperties(node, getCanvasViewId());
	const name = props.name;
	return typeof name === "string" ? name : undefined;
}

interface CanvasRootNodeOptions {
	visibility?: unknown;
	createdBy?: unknown;
	context?: unknown[];
	solutionTags?: SolutionTagInstanceRef[];
}

function buildCanvasRootNode(
	config: CanvasConfig,
	canvasId: string,
	name: string,
	userId: string,
	timestamp: string,
	options?: CanvasRootNodeOptions
) {
	return {
		instanceType: "node" as const,
		space: config.canvasSpaceInstance,
		externalId: canvasId,
		sources: [
			{
				source: {
					type: "container" as const,
					space: config.canvasSpaceCanvas,
					externalId: config.canvasContainerCanvas,
				},
				properties: {
					name,
					visibility: options?.visibility ?? "public",
					updatedAt: timestamp,
					createdBy: options?.createdBy ?? userId,
					updatedBy: userId,
					...(options?.context !== undefined
						? { context: options.context }
						: {}),
					...(options?.solutionTags !== undefined
						? { solutionTags: options.solutionTags }
						: {}),
				},
			},
		],
	};
}

function mergeRcaSolutionTag(
	existingTags: SolutionTagInstanceRef[] | undefined
): SolutionTagInstanceRef[] {
	const rcaTag = rcaSolutionTagInstanceRef();
	if (!existingTags || existingTags.length === 0) {
		return [rcaTag];
	}
	const hasRcaTag = existingTags.some(
		(tag) => tag.space === rcaTag.space && tag.externalId === rcaTag.externalId
	);
	return hasRcaTag ? existingTags : [...existingTags, rcaTag];
}

async function buildRcaCanvasRootNode(
	client: CogniteClient,
	config: CanvasConfig,
	canvasId: string,
	name: string,
	context: unknown[],
	existing?: Record<string, unknown>
) {
	await ensureRcaSolutionTag(client);
	const userId = await resolveCanvasUserId(client);

	return buildCanvasRootNode(
		config,
		canvasId,
		name.trim(),
		userId,
		new Date().toISOString(),
		{
			...(existing
				? {
						visibility: existing.visibility,
						createdBy: existing.createdBy,
					}
				: {}),
			context,
			solutionTags: mergeRcaSolutionTag(
				existing ? readSolutionTagsFromRootProperties(existing) : undefined
			),
		}
	);
}

export async function loadCanvasRootProperties(
	client: CogniteClient,
	canvasId: string,
	space = getCanvasConfig().canvasSpaceInstance
): Promise<Record<string, unknown> | null> {
	const response = await cdfTaskRunner.schedule(() =>
		client.instances.retrieve({
			items: [
				{
					instanceType: "node",
					space,
					externalId: canvasId,
				},
			],
			sources: [{ source: getCanvasViewId() }],
		})
	);

	const item = response?.items?.[0];
	if (!item) return null;
	return extractInstanceProperties(item, getCanvasViewId());
}

async function upsertCanvasRootContext(
	client: CogniteClient,
	config: CanvasConfig,
	canvasId: string,
	context: unknown[]
): Promise<void> {
	const existing = await loadCanvasRootProperties(
		client,
		canvasId,
		config.canvasSpaceInstance
	);
	if (!existing) {
		throw new Error(`Canvas not found: ${canvasId}`);
	}

	const name = typeof existing.name === "string" ? existing.name : "";
	const canvasNode = await buildRcaCanvasRootNode(
		client,
		config,
		canvasId,
		name,
		context,
		existing
	);

	await cdfTaskRunner.schedule(() =>
		client.instances.upsert({
			items: toUpsertItems([canvasNode]),
		})
	);
}

type InstancesListRequest = Parameters<CogniteClient["instances"]["list"]>[0];
type InstancesListItem = Awaited<
	ReturnType<CogniteClient["instances"]["list"]>
>["items"][number];

async function listAllPages(
	client: CogniteClient,
	request: Omit<InstancesListRequest, "cursor">,
	operationName: string
): Promise<InstancesListItem[]> {
	const maxListPages = resolveAppConfig().limits.canvasListMaxPages;
	const items: InstancesListItem[] = [];
	let cursor: string | undefined;

	for (let page = 0; page < maxListPages; page += 1) {
		const response = await cdfTaskRunner.schedule(() =>
			client.instances.list({
				...request,
				cursor,
			})
		);

		items.push(...(response.items ?? []));
		cursor = response.nextCursor;
		if (!cursor) {
			return items;
		}
	}

	throw new Error(
		`${operationName} exceeded MAX_LIST_PAGES (${maxListPages}) while paging CDF instances`
	);
}

function toRefs(items: readonly CanvasDmsInstance[]): CanvasDmsInstanceRef[] {
	return items.map((item) => ({
		instanceType: item.instanceType,
		space: item.space,
		externalId: item.externalId,
	}));
}

export async function upsertInBatches(
	client: CogniteClient,
	instances: CanvasDmsInstance[],
	written: CanvasDmsInstanceRef[] = []
): Promise<CanvasDmsInstanceRef[]> {
	for (const batch of chunk(
		instances,
		resolveAppConfig().limits.upsertBatchSize
	)) {
		await cdfTaskRunner.schedule(() =>
			client.instances.upsert({
				items: toUpsertItems(batch),
			})
		);
		written.push(...toRefs(batch));
	}
	return written;
}

async function listCanvasChildInstances(
	client: CogniteClient,
	canvasId: string,
	instanceType: "node" | "edge"
): Promise<CanvasDmsInstanceRef[]> {
	const items = await listAllPages(
		client,
		{
			instanceType,
			filter: {
				prefix: {
					property: [instanceType, "externalId"],
					value: `${canvasId}_`,
				},
			},
			limit: resolveAppConfig().limits.canvasListPageSize,
		},
		`listCanvasChildInstances(${instanceType})`
	);

	const matches: CanvasDmsInstanceRef[] = [];
	for (const item of items) {
		if (item.externalId && item.space) {
			matches.push({
				instanceType,
				space: item.space,
				externalId: item.externalId,
			});
		}
	}

	return matches;
}

async function deleteInstancesInBatches(
	client: CogniteClient,
	instances: CanvasDmsInstanceRef[]
): Promise<void> {
	for (const batch of chunk(
		instances,
		resolveAppConfig().limits.deleteBatchSize
	)) {
		if (batch.length === 0) continue;
		await cdfTaskRunner.schedule(() =>
			client.instances.delete(toDeleteItems(batch))
		);
	}
}

const lastAppendedByCanvas = new Map<
	string,
	{ externalIds: ReadonlySet<string>; context: unknown[] }
>();

async function rollbackWrittenInstances(
	client: CogniteClient,
	canvasId: string,
	written: CanvasDmsInstanceRef[],
	primaryError: unknown,
	knownCanvasName?: string,
	canvasSpaceInstance?: string
): Promise<never> {
	if (written.length > 0) {
		try {
			await deleteInstancesInBatches(client, [...written].reverse());
		} catch (rollbackErr: unknown) {
			let canvasName = knownCanvasName?.trim() || undefined;
			if (!canvasName) {
				try {
					const root = await loadCanvasRootProperties(
						client,
						canvasId,
						canvasSpaceInstance
					);
					if (typeof root?.name === "string" && root.name.trim()) {
						canvasName = root.name.trim();
					}
				} catch {
					// Best-effort lookup for error reporting
				}
			}
			const label = canvasName ? `"${canvasName}" (${canvasId})` : canvasId;
			const primaryMsg =
				primaryError instanceof Error
					? primaryError.message
					: String(primaryError);
			const rollbackMsg =
				rollbackErr instanceof Error
					? rollbackErr.message
					: String(rollbackErr);
			throw new Error(
				`Canvas write failed (${primaryMsg}) and rollback failed (${rollbackMsg}); partial canvas ${label} may contain incomplete items`
			);
		}
	}
	throw primaryError;
}

/**
 * Create a new canvas from a list of items.
 */
async function createCanvasFromItems(
	client: CogniteClient,
	config: CanvasConfig,
	name: string,
	items: CanvasItem[]
): Promise<string> {
	const canvasId = crypto.randomUUID();

	const {
		nodes: itemNodes,
		edges,
		placements,
	} = buildCanvasNodesAndEdges(items, canvasId, config);

	const context = mergeCanvasContext(
		undefined,
		buildFiltersContextFromPlacements(placements)
	);

	const canvasNode = await buildRcaCanvasRootNode(
		client,
		config,
		canvasId,
		name,
		context
	);

	const nodes = [canvasNode, ...itemNodes];
	const written: CanvasDmsInstanceRef[] = [];

	try {
		await upsertInBatches(client, [...nodes, ...edges], written);
	} catch (err: unknown) {
		await rollbackWrittenInstances(
			client,
			canvasId,
			written,
			err,
			name,
			config.canvasSpaceInstance
		);
	}

	return canvasId;
}

/**
 * Find primary industrial canvas root nodes whose display name starts with
 * `namePrefix` (trimmed). Excludes auto-save and other version copies linked
 * via `sourceCanvasId`.
 */
export async function findCanvasesByNamePrefix(
	client: CogniteClient,
	namePrefix: string
): Promise<CanvasSummary[]> {
	const trimmed = namePrefix.trim();
	if (!trimmed) return [];

	const items = await listAllPages(
		client,
		{
			instanceType: "node",
			sources: [{ source: getCanvasViewId() }],
			filter: primaryCanvasRootsPrefixFilter(trimmed),
			limit: resolveAppConfig().limits.canvasListPageSize,
		},
		"findCanvasesByNamePrefix"
	);

	const matches: CanvasSummary[] = [];
	for (const item of items) {
		if (item.externalId && item.space) {
			matches.push({
				externalId: item.externalId,
				space: item.space,
				name: extractCanvasName(item)?.trim() ?? "",
			});
		}
	}

	return matches;
}

/**
 * Pure unique-name selection over already-fetched canvas names.
 * Returns `base` when unused, otherwise the first free `base (n)` for n >= 2.
 * Names that merely share the prefix (e.g. `base Station`) never block.
 */
export function selectUniqueCanvasName(
	takenNames: readonly string[],
	baseName: string
): string {
	const trimmed = baseName.trim();
	if (!trimmed) {
		throw new Error("Canvas name cannot be empty");
	}

	const taken = new Set(
		takenNames.map((name) => name.trim()).filter((name) => name.length > 0)
	);

	if (!taken.has(trimmed)) {
		return trimmed;
	}

	for (let n = 2; n < 1000; n++) {
		const candidate = `${trimmed} (${n})`;
		if (!taken.has(candidate)) {
			return candidate;
		}
	}

	throw new Error("Could not find unique canvas name");
}

/**
 * Return a unique canvas display name by appending " (2)", " (3)", etc.
 * Single prefix fetch + in-memory selection (no per-candidate queries).
 */
export async function uniqueCanvasName(
	client: CogniteClient,
	baseName: string,
	preFetchedCandidates?: CanvasSummary[]
): Promise<string> {
	const trimmed = baseName.trim();
	if (!trimmed) {
		throw new Error("Canvas name cannot be empty");
	}

	const candidates =
		preFetchedCandidates ?? (await findCanvasesByNamePrefix(client, trimmed));
	return selectUniqueCanvasName(
		candidates.map((candidate) => candidate.name),
		trimmed
	);
}

/**
 * Create an empty industrial canvas (root node only).
 */
export async function createEmptyCanvas(
	client: CogniteClient,
	config: CanvasConfig,
	name: string
): Promise<string> {
	return createCanvasFromItems(client, config, name, []);
}

/**
 * Clear old child nodes/edges and refresh the root canvas metadata,
 * preserving existing visibility, createdBy, and solutionTags (plus RCA tag).
 */
export async function resetCanvasShell(
	client: CogniteClient,
	config: CanvasConfig,
	canvasId: string,
	name: string
): Promise<void> {
	const trimmedName = name.trim();
	if (!trimmedName) {
		throw new Error("Canvas name cannot be empty");
	}

	const recentlyAppended = lastAppendedByCanvas.get(canvasId);
	lastAppendedByCanvas.delete(canvasId);

	const childNodes = await listCanvasChildInstances(client, canvasId, "node");
	const childEdges = await listCanvasChildInstances(client, canvasId, "edge");
	const toDelete = [...childEdges, ...childNodes].filter(
		(ref) => !recentlyAppended?.externalIds.has(ref.externalId)
	);

	await deleteInstancesInBatches(client, toDelete);

	const existing = await loadCanvasRootProperties(
		client,
		canvasId,
		config.canvasSpaceInstance
	);
	const canvasNode = await buildRcaCanvasRootNode(
		client,
		config,
		canvasId,
		trimmedName,
		recentlyAppended?.context ?? [],
		existing ?? undefined
	);

	await cdfTaskRunner.schedule(() =>
		client.instances.upsert({
			items: toUpsertItems([canvasNode]),
		})
	);
}

/**
 * Build a Fusion deep link for a canvas, resolving cluster and organization from CDF.
 * Returns undefined when the organization or cluster cannot be resolved.
 */
export async function resolveCanvasFusionLink(
	client: CogniteClient,
	project: string,
	canvasId: string
): Promise<string | undefined> {
	let cluster: string | undefined;
	try {
		cluster = new URL(client.getBaseUrl()).host || undefined;
	} catch {
		cluster = undefined;
	}

	let organization: string | undefined;
	try {
		const response = await cdfTaskRunner.schedule(() =>
			client.get<{ organization?: string }>(`/api/v1/projects/${project}`)
		);
		organization = response.data?.organization?.trim() || undefined;
	} catch {
		// Fall back to configured fallbackOrganization
	}

	return buildCanvasFusionUrl(canvasId, {
		project,
		subdomain: organization,
		cluster,
	});
}

/**
 * Append canvas items that already have absolute x/y positions.
 */
export async function appendPlacedCanvasItems(
	client: CogniteClient,
	config: CanvasConfig,
	canvasId: string,
	items: CanvasItem[]
): Promise<{ nodesWritten: number; itemsRequested: number }> {
	if (items.length === 0) {
		return { nodesWritten: 0, itemsRequested: 0 };
	}

	const { nodes, edges, placements } = buildCanvasNodesAndEdges(
		items,
		canvasId,
		config
	);

	const written: CanvasDmsInstanceRef[] = [];
	try {
		await upsertInBatches(client, [...nodes, ...edges], written);

		const root = await loadCanvasRootProperties(
			client,
			canvasId,
			config.canvasSpaceInstance
		);
		const context = mergeCanvasContext(
			Array.isArray(root?.context) ? root.context : undefined,
			buildFiltersContextFromPlacements(placements)
		);
		await upsertCanvasRootContext(client, config, canvasId, context);

		lastAppendedByCanvas.set(canvasId, {
			externalIds: new Set(written.map((item) => item.externalId)),
			context,
		});
	} catch (err: unknown) {
		await rollbackWrittenInstances(
			client,
			canvasId,
			written,
			err,
			undefined,
			config.canvasSpaceInstance
		);
	}

	return { nodesWritten: nodes.length, itemsRequested: items.length };
}
