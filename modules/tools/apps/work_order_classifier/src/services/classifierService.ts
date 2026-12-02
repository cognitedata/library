/**
 * Classifier CDF service – work order fetch, classify, write-back.
 * Uses Cognite SDK (client.instances.query and client.instances.upsert) for the
 * DMS Instances API – not manual fetch or the deprecated graphql path.
 */

import type {
	CogniteClient,
	FilterDefinition,
	QuerySelectV3,
	QueryTableExpressionV3,
} from "@cognite/sdk";
import { getAppConfig } from "@/app-config/runtime";
import { getClientConfigOrNull } from "@/utils/api";
import { withCdfThrottle } from "@/utils/cdf-request";
import {
	constructAgentMessageText,
	extractClassificationResult,
	filterFailureModesByAssetClass,
	findFailureModeByIdFromConfig,
	getNestedValue,
} from "../lib/classifier";
import type { ConfigData, RawAgentResponse, WorkOrder } from "../types";
import type { InstanceSource, ViewReference } from "../utils/cdf";
import { extractInstanceProps } from "../utils/cdf";
import { agentChat } from "./agentsService";

function resultSetName(): string {
	return getAppConfig().workOrders.resultSetName;
}

function pageLimit(): number {
	return getAppConfig().fetch.pageLimit;
}

function lookupLimit(): number {
	return getAppConfig().fetch.lookupLimit;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value != null && typeof value === "object" && !Array.isArray(value);
}

function isPropertyMap(
	value: unknown
): value is NonNullable<InstanceSource["properties"]> {
	return isRecord(value);
}

function toInstanceSource(node: unknown): InstanceSource {
	const record = isRecord(node) ? node : {};
	return {
		externalId: typeof record.externalId === "string" ? record.externalId : "",
		space: typeof record.space === "string" ? record.space : "",
		properties: isPropertyMap(record.properties)
			? record.properties
			: undefined,
	};
}

/**
 * Asset-class path used by filters, select, and extraction.
 * An unset path uses the configured default. Select and extraction previously
 * treated an unset path as empty, so an unset path now selects the first path
 * segment and can chain related views when those views are configured.
 */
function resolvePathToAssetClass(config: ConfigData): string {
	return (
		config.path_to_asset_class_work_orders ??
		getAppConfig().workOrders.defaultPathToAssetClass
	);
}

/**
 * Text fields for select and extraction.
 * A null list uses the config default. An empty list stays empty.
 */
function resolveTextFields(config: ConfigData): string[] {
	return (
		config.work_order_text_fields ??
		getAppConfig().defaults.work_order_text_fields
	);
}

/**
 * Work-order view used for select, query, property extraction, and write-back.
 * Unset space and version use the data-model defaults. An unset view external id
 * uses the config default. Property extraction previously used a different
 * external-id fallback than the query, and the query used an empty space when
 * model space was unset.
 */
function resolveViewRef(config: ConfigData): ViewReference {
	return {
		space: config.model_space ?? getAppConfig().dataModel.defaultSpace,
		externalId:
			config.work_order_view_external_id ??
			getAppConfig().defaults.work_order_view_external_id ??
			"",
		version: config.model_version ?? getAppConfig().dataModel.defaultVersion,
	};
}

function assetClassSegments(config: ConfigData): string[] {
	return resolvePathToAssetClass(config)
		.split(",")
		.map((segment) => segment.trim())
		.filter(Boolean);
}

/**
 * Asset-class filter. A single segment is a direct `in` filter.
 * Longer paths walk each relation with a DMS `nested` filter so the leaf
 * property is applied on the related node, not on the work order.
 */
function buildAssetClassFilter(
	segments: string[],
	values: string[]
): FilterDefinition {
	const leaf: FilterDefinition = {
		in: { property: [segments[segments.length - 1]], values },
	};
	return segments.slice(0, -1).reduceRight<FilterDefinition>(
		(filter, scope) => ({
			nested: { scope: [scope], filter },
		}),
		leaf
	);
}

/** Build DMS query filter for node space (optional) and asset class (optional). */
function buildNodesFilter(
	config: ConfigData,
	options: {
		instanceSpace?: boolean;
		assetClasses?: string[];
		lookupEquals?: Array<{ property: string; value: string }>;
	}
): FilterDefinition | undefined {
	const clauses: FilterDefinition[] = [];
	const space = config.work_order_instance_space?.trim();
	if (options.instanceSpace && space) {
		clauses.push({ equals: { property: ["node", "space"], value: space } });
	}
	if (options.assetClasses && options.assetClasses.length > 0) {
		const segments = assetClassSegments(config);
		if (segments.length > 0) {
			clauses.push(buildAssetClassFilter(segments, options.assetClasses));
		}
	}
	if (options.lookupEquals && options.lookupEquals.length > 0) {
		const orClauses = options.lookupEquals.map(({ property, value }) => {
			const path =
				property === "externalId" ? ["node", "externalId"] : [property];
			return { equals: { property: path, value } };
		});
		clauses.push({ or: orClauses });
	}
	if (clauses.length === 0) return undefined;
	if (clauses.length === 1) return clauses[0];
	return { and: clauses };
}

/** Extra display properties from CogniteActivity / CogniteSchedulable / CogniteSourceable. */
function extraDisplayProperties(): string[] {
	return getAppConfig().workOrders.extraDisplayProperties;
}

/**
 * Properties to select from the work order view (text fields + top-level path for asset class + extra display).
 * Only direct view properties are allowed. For multi-segment paths we do not rely on nested data in the
 * work order response; related node properties are fetched via separate result sets when related views are configured.
 */
function getSelectProperties(config: ConfigData): string[] {
	const textFields = resolveTextFields(config);
	const pathStr = resolvePathToAssetClass(config);
	const pathParts = pathStr
		.split(",")
		.map((s) => s.trim())
		.filter(Boolean);
	const viewOnly = new Set<string>([
		...textFields,
		...extraDisplayProperties(),
	]);
	if (pathParts.length > 0) viewOnly.add(pathParts[0]);
	return Array.from(viewOnly);
}

/** Path segments and related views for asset class; undefined when path is single-segment or related views not configured. */
function getAssetClassPathConfig(config: ConfigData): {
	segments: string[];
	relatedViews: ViewReference[];
} | null {
	const pathStr = resolvePathToAssetClass(config);
	const segments = pathStr
		.split(",")
		.map((s) => s.trim())
		.filter(Boolean);
	if (segments.length <= 1) return null;
	const relatedViews = config.path_to_asset_class_related_views ?? [];
	if (relatedViews.length !== segments.length - 1) return null;
	return { segments, relatedViews };
}

/**
 * Build with/select for a query that includes chained result sets for related nodes (asset class path).
 * Uses DMS "nodes from X through { source, identifier }" so properties from related nodes are selected in separate result sets.
 */
function buildWithSelectForAssetClassPath(
	config: ConfigData,
	pathConfig: NonNullable<ReturnType<typeof getAssetClassPathConfig>>,
	baseFilter: FilterDefinition | undefined
): {
	withClause: Record<string, QueryTableExpressionV3>;
	selectClause: Record<string, QuerySelectV3>;
	leafSetName: string;
} {
	const {
		space: viewSpace,
		externalId: viewExternalId,
		version: viewVersion,
	} = resolveViewRef(config);
	const { segments, relatedViews } = pathConfig;
	const workOrderView = {
		type: "view" as const,
		space: viewSpace,
		externalId: viewExternalId,
		version: viewVersion,
	};

	const withClause: Record<string, QueryTableExpressionV3> = {
		[resultSetName()]: { nodes: baseFilter ? { filter: baseFilter } : {} },
	};
	const selectClause: Record<string, QuerySelectV3> = {
		[resultSetName()]: {
			sources: [
				{ source: workOrderView, properties: getSelectProperties(config) },
			],
		},
	};

	let prevSetName = resultSetName();
	for (let i = 0; i < segments.length - 1; i++) {
		const relSetName = `related${i}`;
		const throughSource =
			i === 0
				? workOrderView
				: { type: "view" as const, ...relatedViews[i - 1] };
		withClause[relSetName] = {
			nodes: {
				from: prevSetName,
				direction: "outwards" as const,
				through: {
					source: throughSource,
					identifier: segments[i],
				},
			},
		};
		prevSetName = relSetName;
	}
	const leafSetName = prevSetName;
	for (let i = 0; i < relatedViews.length; i++) {
		selectClause[`related${i}`] = {
			sources: [
				{
					source: { type: "view" as const, ...relatedViews[i] },
					properties: [segments[i + 1]],
				},
			],
		};
	}

	return { withClause, selectClause, leafSetName };
}

/**
 * Query work order instances via DMS Instances API (POST .../models/instances/query).
 * When path_to_asset_class_work_orders has multiple segments and path_to_asset_class_related_views is set,
 * adds chained result sets so that properties from related nodes (e.g. asset → assetClass → name) are retrieved
 * and merged into each work order as _resolvedAssetClass by joining relation
 * references to result-set nodes. Result sets are sets of nodes, so a shared
 * asset appears once and cannot be paired by array index.
 */
async function instancesQuery(
	client: CogniteClient | null,
	config: ConfigData,
	options: {
		limit: number;
		instanceSpace?: boolean;
		assetClasses?: string[];
		lookupEquals?: Array<{ property: string; value: string }>;
	}
): Promise<unknown[]> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg || !client) {
		throw new Error("Client not ready");
	}
	const {
		space: viewSpace,
		externalId: viewExternalId,
		version: viewVersion,
	} = resolveViewRef(config);
	const filter = buildNodesFilter(config, {
		instanceSpace: options.instanceSpace,
		assetClasses: options.assetClasses,
		lookupEquals: options.lookupEquals,
	});

	const pathConfig = getAssetClassPathConfig(config);
	const useChainedSets =
		pathConfig != null &&
		pathConfig.segments.length >= 2 &&
		pathConfig.relatedViews.length === pathConfig.segments.length - 1;

	let withClause: Record<string, QueryTableExpressionV3>;
	let selectClause: Record<string, QuerySelectV3>;
	let leafSetName: string | null = null;

	if (useChainedSets && pathConfig) {
		const built = buildWithSelectForAssetClassPath(config, pathConfig, filter);
		withClause = built.withClause;
		selectClause = built.selectClause;
		leafSetName = built.leafSetName;
	} else {
		withClause = {
			[resultSetName()]: { nodes: filter ? { filter } : {} },
		};
		selectClause = {
			[resultSetName()]: {
				sources: [
					{
						source: {
							type: "view" as const,
							space: viewSpace,
							externalId: viewExternalId,
							version: viewVersion,
						},
						properties: getSelectProperties(config),
					},
				],
			},
		};
	}

	const allFlattened: Record<string, unknown>[] = [];
	let cursors: Record<string, string> | undefined;

	do {
		const result = await withCdfThrottle(() =>
			client.instances.query({
				with: withClause,
				select: selectClause,
				parameters: {
					limit: Math.min(options.limit - allFlattened.length, pageLimit()),
				},
				...(cursors ? { cursors } : {}),
			})
		);
		const items = (result.items ?? result) as Record<string, unknown>;
		const resultSet = items[resultSetName()];
		const pageItems: unknown[] = Array.isArray(resultSet)
			? resultSet
			: resultSet && typeof resultSet === "object" && "items" in resultSet
				? (resultSet as { items: unknown[] }).items
				: [];

		const pageFlattened = pageItems.map((node) =>
			flattenQueryNode(node, config)
		);

		if (leafSetName && pathConfig) {
			const nodeMaps = pathConfig.relatedViews.map((view, index) =>
				indexResultSet(readResultSet(items[`related${index}`]), view)
			);
			for (const row of pageFlattened) {
				const name = resolvedAssetClassName(row, pathConfig.segments, nodeMaps);
				if (name == null) row._assetClassUnresolved = true;
				else row._resolvedAssetClass = name;
			}
		}

		allFlattened.push(...pageFlattened);

		const nextCursor = (result as { nextCursor?: Record<string, string> })
			.nextCursor;
		cursors =
			nextCursor && Object.keys(nextCursor).length > 0 ? nextCursor : undefined;
	} while (cursors && allFlattened.length < options.limit);

	return allFlattened;
}

/**
 * Flatten a DMS query node into the shape expected by extractWorkOrdersFromItems
 * using the work order view reference from config.
 */
function readResultSet(value: unknown): unknown[] {
	if (Array.isArray(value)) return value;
	if (isRecord(value) && Array.isArray(value.items)) return value.items;
	throw new Error(
		"Asset class path could not be resolved: related result set was missing"
	);
}

function relationTargets(
	value: unknown
): Array<{ space: string; externalId: string }> {
	const values = Array.isArray(value) ? value : value == null ? [] : [value];
	const targets: Array<{ space: string; externalId: string }> = [];
	for (const item of values) {
		if (!isRecord(item)) continue;
		if (typeof item.space !== "string" || typeof item.externalId !== "string") {
			continue;
		}
		if (item.space.length === 0 || item.externalId.length === 0) continue;
		targets.push({ space: item.space, externalId: item.externalId });
	}
	return targets;
}

function indexResultSet(
	nodes: unknown[],
	view: ViewReference
): Map<string, Record<string, unknown>> {
	const indexed = new Map<string, Record<string, unknown>>();
	for (const node of nodes) {
		if (!isRecord(node)) continue;
		const props = extractInstanceProps<Record<string, unknown>>(
			toInstanceSource(node),
			view
		);
		if (props.space.length === 0 || props.externalId.length === 0) continue;
		indexed.set(`${props.space}:${props.externalId}`, props);
	}
	return indexed;
}

/**
 * Walk work order -> intermediate nodes -> leaf by instance key.
 * Returns the first non-blank leaf property, or undefined when the chain breaks.
 */
function resolvedAssetClassName(
	workOrder: Record<string, unknown>,
	segments: string[],
	nodeMaps: ReadonlyArray<Map<string, Record<string, unknown>>>
): string | undefined {
	let targets = relationTargets(workOrder[segments[0]]);
	for (let hop = 0; hop < nodeMaps.length - 1; hop++) {
		const next: Array<{ space: string; externalId: string }> = [];
		const map = nodeMaps[hop];
		if (!map) continue;
		for (const target of targets) {
			const node = map.get(`${target.space}:${target.externalId}`);
			if (!node) continue;
			next.push(...relationTargets(node[segments[hop + 1]]));
		}
		targets = next;
	}
	const leafMap = nodeMaps[nodeMaps.length - 1];
	const leafProperty = segments[segments.length - 1];
	if (!leafMap || leafProperty == null) return undefined;
	for (const target of targets) {
		const node = leafMap.get(`${target.space}:${target.externalId}`);
		const name = node?.[leafProperty];
		if (name != null && String(name).trim() !== "") return String(name);
	}
	return undefined;
}

function flattenQueryNode(
	node: unknown,
	config: ConfigData
): Record<string, unknown> {
	const viewRef = resolveViewRef(config);
	return extractInstanceProps<Record<string, unknown>>(
		toInstanceSource(node),
		viewRef
	);
}

function extractWorkOrdersFromItems(
	config: ConfigData,
	rawItems: Record<string, unknown>[]
): WorkOrder[] {
	const pathToAssetClass = resolvePathToAssetClass(config);
	const textFields = resolveTextFields(config);
	return rawItems.map((raw) => {
		const textParts = textFields
			.map((f) => (raw[f] != null ? String(raw[f]).trim() : ""))
			.filter(Boolean);
		// Prefer asset class resolved from related result sets (DMS query with chained with/select).
		// Only use getNestedValue for single-segment paths or when related views were not configured.
		const resolved = raw._resolvedAssetClass as string | undefined;
		const unresolved = raw._assetClassUnresolved === true;
		const fromPath =
			pathToAssetClass && resolved === undefined && !unresolved
				? ((getNestedValue(raw, pathToAssetClass) as string) ?? undefined)
				: undefined;
		const assetClass = resolved ?? fromPath;
		const {
			_resolvedAssetClass: _,
			_assetClassUnresolved: __,
			...rest
		} = raw as Record<string, unknown>;
		return {
			...rest,
			text: textParts.join("\n").trim(),
			asset_class: assetClass,
			asset_class_unresolved: unresolved || assetClass == null,
			externalId: raw.externalId != null ? String(raw.externalId) : undefined,
			name: raw.name != null ? String(raw.name) : undefined,
			description:
				raw.description != null ? String(raw.description) : undefined,
		} as WorkOrder;
	});
}

export async function getWorkOrderById(
	client: CogniteClient | null,
	config: ConfigData,
	workOrderId: string
): Promise<WorkOrder | null> {
	const id = workOrderId.trim();
	const raw = config.work_order_lookup_fields;
	const lookupFields =
		Array.isArray(raw) && raw.length > 0
			? raw
			: getAppConfig().workOrders.emptyLookupFields;
	const lookupEquals = lookupFields.map((property) => ({
		property,
		value: id,
	}));
	const items = await instancesQuery(client, config, {
		limit: lookupLimit(),
		instanceSpace: true,
		lookupEquals,
	});
	const workOrders = extractWorkOrdersFromItems(
		config,
		items as Record<string, unknown>[]
	);
	return workOrders[0] ?? null;
}

export async function getWorkOrdersWithAssetFilter(
	client: CogniteClient | null,
	config: ConfigData,
	limit: number,
	assetClasses: string[]
): Promise<WorkOrder[]> {
	const hasAssetClassFilter = assetClasses.length > 0;
	const items = await instancesQuery(client, config, {
		limit,
		instanceSpace: true,
		assetClasses: hasAssetClassFilter ? assetClasses : undefined,
	});

	return extractWorkOrdersFromItems(config, items as Record<string, unknown>[]);
}

export async function classifyWorkOrder(
	client: CogniteClient | null,
	config: ConfigData,
	text: string,
	assetClass: string,
	agentId: string
): Promise<RawAgentResponse> {
	const failureModes = config.failure_modes ?? [];
	const filtered = filterFailureModesByAssetClass(failureModes, assetClass);
	const messageText = constructAgentMessageText(text, filtered);
	const result = await agentChat(client, agentId, messageText);
	if ("error" in result) {
		return { error: result.error };
	}
	return {
		text: result.text,
		filtering_metadata: {
			total_failure_modes: failureModes.length,
			filtered_failure_modes: filtered.length,
			asset_class_used: assetClass,
			was_filtered: filtered.length < failureModes.length,
		},
	};
}

export function extractClassificationResultWithConfig(
	response: RawAgentResponse,
	config: ConfigData
) {
	return extractClassificationResult(response, (id) =>
		findFailureModeByIdFromConfig(config, id)
	);
}

/**
 * Update work order classification via DMS Instances API (SDK instances.upsert).
 * Uses items/sources format per data-modeling rule.
 */
export async function updateWorkOrderClassification(
	client: CogniteClient | null,
	config: ConfigData,
	workOrderExternalId: string,
	newClassification: string
): Promise<{ success: boolean; error?: string }> {
	if (!client) return { success: false, error: "Client not available" };
	const space = config.work_order_instance_space ?? "";
	const {
		space: viewSpace,
		externalId: viewExternalId,
		version: viewVersion,
	} = resolveViewRef(config);
	const classificationField = config.work_order_classification_field ?? "";
	if (!classificationField)
		return { success: false, error: "Classification field not configured" };
	try {
		await withCdfThrottle(() =>
			client.instances.upsert({
				items: [
					{
						instanceType: "node",
						space,
						externalId: workOrderExternalId,
						sources: [
							{
								source: {
									type: "view",
									space: viewSpace,
									externalId: viewExternalId,
									version: viewVersion,
								},
								properties: { [classificationField]: newClassification },
							},
						],
					},
				],
			})
		);
		return { success: true };
	} catch (err) {
		const message = err instanceof Error ? err.message : String(err);
		return { success: false, error: message };
	}
}
