/**
 * Canvas Builder Service
 * Create, update, and validate CDF industrial canvases
 */

import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	getCanvasConfig,
	getCanvasViewId,
	getViewKey,
	viewIdToSource,
} from "../config";
import type { CanvasConfig, CanvasItem, CanvasSummary } from "../types";
import { cdfApiFetch, parseJsonResponse } from "../utils/api-helpers";
import {
	buildFiltersContextFromPlacements,
	mergeCanvasContext,
} from "../utils/canvas-context";
import {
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
import { extractInstanceProperties } from "../utils/cdf-helpers";
import { nowIsoMs } from "../utils/datetime";
import { generateUuid } from "../utils/uuid";

function chunk<T>(items: T[], size: number): T[][] {
	const batches: T[][] = [];
	for (let i = 0; i < items.length; i += size) {
		batches.push(items.slice(i, i + size));
	}
	return batches;
}

function canvasViewPropertyPath(property: string): string[] {
	return [getCanvasViewId().space, getViewKey(getCanvasViewId()), property];
}

/** Container/view externalId path used by canvas-sdk list filters (no version suffix). */
function canvasContainerPropertyPath(property: string): string[] {
	return [getCanvasViewId().space, getCanvasViewId().externalId, property];
}

function canvasNamePropertyPath(): string[] {
	return canvasViewPropertyPath("name");
}

/** Exclude auto-save and other historical versions (see Fusion `getHistoricalVersions`). */
function primaryCanvasRootsFilter(canvasName: string) {
	return {
		and: [
			{
				equals: {
					property: canvasNamePropertyPath(),
					value: canvasName,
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
		nowIsoMs(),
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
			sources: [viewIdToSource(getCanvasViewId())],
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

const MAX_LIST_PAGES = 20;

type InstancesListRequest = Parameters<CogniteClient["instances"]["list"]>[0];
type InstancesListItem = Awaited<
	ReturnType<CogniteClient["instances"]["list"]>
>["items"][number];

async function listAllPages(
	client: CogniteClient,
	request: Omit<InstancesListRequest, "cursor">,
	operationName: string
): Promise<InstancesListItem[]> {
	const items: InstancesListItem[] = [];
	let cursor: string | undefined;

	for (let page = 0; page < MAX_LIST_PAGES; page += 1) {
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
		`${operationName} exceeded MAX_LIST_PAGES (${MAX_LIST_PAGES}) while paging CDF instances`
	);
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
			limit: 1000,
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
	const canvasId = generateUuid();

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
		for (const batch of chunk(
			[...nodes, ...edges],
			resolveAppConfig().limits.upsertBatchSize
		)) {
			await cdfTaskRunner.schedule(() =>
				client.instances.upsert({
					items: toUpsertItems(batch),
				})
			);
			for (const item of batch) {
				written.push({
					instanceType: item.instanceType,
					space: item.space,
					externalId: item.externalId,
				});
			}
		}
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
 * Find primary industrial canvas root nodes with an exact display name (trimmed).
 * Excludes auto-save and other version copies linked via `sourceCanvasId`.
 */
export async function findCanvasesByName(
	client: CogniteClient,
	canvasName: string
): Promise<CanvasSummary[]> {
	const trimmed = canvasName.trim();
	if (!trimmed) return [];

	const items = await listAllPages(
		client,
		{
			instanceType: "node",
			sources: [viewIdToSource(getCanvasViewId())],
			filter: primaryCanvasRootsFilter(trimmed),
			limit: 1000,
		},
		"findCanvasesByName"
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
 * Find primary industrial canvas root nodes whose display name starts with
 * `namePrefix` (trimmed). Excludes auto-save and other version copies linked
 * via `sourceCanvasId`.
 *
 * Single paginated query intended for conflict detection + unique-name
 * selection: one prefix fetch replaces N exact-match `findCanvasesByName`
 * calls. Callers filter the result in memory (exact match vs `base (n)`).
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
			sources: [viewIdToSource(getCanvasViewId())],
			filter: primaryCanvasRootsPrefixFilter(trimmed),
			limit: 1000,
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
 * Returns undefined when the organization cannot be resolved and no fallbackOrganization is configured.
 */
export async function resolveCanvasFusionLink(
	client: CogniteClient,
	project: string,
	canvasId: string
): Promise<string | undefined> {
	let cluster: string;
	try {
		cluster = extractClusterFromUrl(client.getBaseUrl());
	} catch {
		cluster = "westeurope-1";
	}

	let organization: string | undefined;
	try {
		const projectUrl = `${client.getBaseUrl()}/api/v1/projects/${project}`;
		const response = await cdfApiFetch(client, projectUrl, { method: "GET" });
		if (response.ok) {
			const data = await parseJsonResponse<{ organization?: string }>(response);
			organization = data.organization?.trim() || undefined;
		}
	} catch {
		// Fall back to configured fallbackOrganization
	}

	organization ??=
		resolveAppConfig().fusion.fallbackOrganization?.trim() || undefined;
	if (!organization) {
		return undefined;
	}

	return generateCanvasLink(canvasId, project, cluster, organization);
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
		for (const batch of chunk(
			[...nodes, ...edges],
			resolveAppConfig().limits.upsertBatchSize
		)) {
			await cdfTaskRunner.schedule(() =>
				client.instances.upsert({
					items: toUpsertItems(batch),
				})
			);
			for (const item of batch) {
				written.push({
					instanceType: item.instanceType,
					space: item.space,
					externalId: item.externalId,
				});
			}
		}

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

/**
 * Generate a Fusion link to the canvas.
 */
export function generateCanvasLink(
	canvasId: string,
	project: string,
	cluster: string,
	organization: string,
	workspace?: string,
	config?: AppConfig
): string {
	const { fusion, cluster: clusterConfig } = resolveAppConfig(config);
	const host = `${organization}${fusion.hostSuffix}`;
	const canvasWorkspace = workspace ?? fusion.canvasWorkspace;
	return `https://${host}/${project}/industrial-canvas/canvas?canvasId=${canvasId}&cluster=${cluster}.${clusterConfig.apiHostSuffix}&workspace=${canvasWorkspace}`;
}

/**
 * Extract the cluster name from a CDF base URL.
 */
export function extractClusterFromUrl(
	baseUrl: string,
	config?: AppConfig
): string {
	const { apiHostSuffix, hostAliases } = resolveAppConfig(config).cluster;
	const host = baseUrl.replace("https://", "");
	return hostAliases[host] ?? host.replace(`.${apiHostSuffix}`, "");
}
