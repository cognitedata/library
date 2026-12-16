/**
 * CDF utilities for instance operations
 *
 * Following patterns from:
 * - learning/javascript-sdk/fetch-instances-from-view.md
 * - learning/javascript-sdk/unwrap-instance-properties.md
 */

import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

import { type CDFInstanceLike, type CDFNode, assertCDFNodes } from "./type-guards";

const log = createLogger("cdf/index");

// ============================================================================
// Types
// ============================================================================

/**
 * Reference to a CDF view
 */
export interface ViewReference {
  space: string;
  externalId: string;
  version: string;
}

/**
 * Options for fetching instances
 */
export interface FetchInstancesOptions {
  /** Page size when paginateAll is true; otherwise max items for a single page. */
  limit?: number;
  /** When set, fetches a single page starting at this cursor (caller-managed pagination). */
  cursor?: string;
  /**
   * When true, follows `nextCursor` until exhausted (`limit` is page size).
   * Default false so top-N callers (e.g. asset card) stay bounded.
   */
  paginateAll?: boolean;
  /** Filter definition - must match CDF FilterDefinition type */
  filter?: unknown;
  sort?: Array<{
    property: string[];
    direction?: "ascending" | "descending";
    nullsFirst?: boolean;
  }>;
}

/** One page from `instances.list` (items + optional next cursor). */
export type InstancesListPage<T = unknown> = {
  items: T[];
  nextCursor?: string;
};

/**
 * Follows `nextCursor` until exhausted. Pass a `fetchPage` that wraps the SDK call
 * (e.g. with `withDmsLeafRetry`) so retries stay per-page.
 */
export async function paginateInstancesList<T>(
  fetchPage: (cursor: string | undefined) => Promise<InstancesListPage<T>>
): Promise<T[]> {
  const all: T[] = [];
  let cursor: string | undefined;
  do {
    const page = await fetchPage(cursor);
    all.push(...(page.items ?? []));
    cursor = page.nextCursor;
  } while (cursor);
  return all;
}

/**
 * Safely extracts a string property from an object
 *
 * CRITICAL GOTCHA: String(null) returns "null", not empty string!
 *
 * @example
 * ```typescript
 * // ❌ WRONG - null becomes "null"
 * const value = String(props.value || "");
 *
 * // ✅ CORRECT - Use this utility
 * const value = extractStringProperty(props, 'name', '');
 * ```
 */
export function extractStringProperty(
  obj: Record<string, unknown>,
  key: string,
  defaultValue = ""
): string {
  const value = obj[key];
  if (value == null) return defaultValue;
  return String(value);
}

/**
 * Safely extracts a number property from an object
 */
export function extractNumberProperty(
  obj: Record<string, unknown>,
  key: string,
  defaultValue = 0
): number {
  const value = obj[key];
  if (value == null) return defaultValue;
  const num = Number(value);
  return Number.isNaN(num) ? defaultValue : num;
}

/**
 * Safely extracts a boolean property from an object
 */
export function extractBooleanProperty(
  obj: Record<string, unknown>,
  key: string,
  defaultValue = false
): boolean {
  const value = obj[key];
  if (value == null) return defaultValue;
  return Boolean(value);
}

// ============================================================================
// Instance Property Extraction
// ============================================================================

/**
 * Extracts properties from a CDF instance using the view reference
 *
 * CRITICAL GOTCHAS:
 * 1. Properties Structure: properties[space][externalId/version] (slash, not colon)
 * 2. Multiple fallback formats are handled automatically
 *
 * @example
 * ```typescript
 * const props = extractInstanceProps<MyType>(instance, viewRef);
 * const name = props.name != null ? String(props.name) : "";
 * ```
 */
export function extractInstanceProps<T extends Record<string, unknown>>(
  node: CDFInstanceLike,
  view: ViewReference
): T & { externalId: string; space: string } {
  // Primary format: properties[space][externalId/version]
  const viewKey = `${view.externalId}/${view.version}`;
  let props = node.properties?.[view.space]?.[viewKey];

  // Fallback 1: properties[space:externalId:version] (legacy format)
  if (!props) {
    const legacyKey = `${view.space}:${view.externalId}:${view.version}`;
    props = node.properties?.[view.space]?.[legacyKey];
  }

  // Fallback 2: properties[externalId/version] (direct)
  if (!props) {
    props = node.properties?.[viewKey];
  }

  // Fallback 3: properties[externalId] (no version)
  if (!props) {
    props = node.properties?.[view.externalId];
  }

  const extractedProps = props || {};
  if (!props) {
    log.warn("[extractInstanceProps] No properties found for view", {
      viewSpace: view.space,
      viewKey: `${view.externalId}/${view.version}`,
      nodeExternalId: node.externalId,
      nodeSpace: node.space,
      availableSpaces: node.properties ? Object.keys(node.properties) : [],
      availableKeys: node.properties
        ? Object.entries(node.properties).flatMap(([s, v]) =>
            typeof v === "object" && v ? Object.keys(v).map((k) => `${s}/${k}`) : []
          )
        : [],
    });
  }
  const internalId =
    extractedProps.sourceId ?? extractedProps.source ?? (node as { id?: unknown }).id;
  const numericFromInternal =
    internalId != null && internalId !== "" && !Number.isNaN(Number(internalId))
      ? Number(internalId)
      : undefined;
  const numericFromPropsId =
    extractedProps.id != null &&
    extractedProps.id !== "" &&
    !Number.isNaN(Number(extractedProps.id))
      ? Number(extractedProps.id)
      : undefined;

  const merged: Record<string, unknown> = {
    externalId: node.externalId,
    space: node.space,
    ...(extractedProps as Record<string, unknown>),
    // Prefer a numeric CDF resource id from sourceId/source; do not let null `id` from DMS wipe it.
    id: numericFromInternal ?? numericFromPropsId,
  };
  return merged as T & { externalId: string; space: string };
}

/**
 * Merges properties from ALL view/container buckets on a DMS node into a flat object,
 * then overlays the primary view bucket (primary wins on key conflicts).
 *
 * Use instead of bare `extractInstanceProps` when instances may store inherited
 * properties (e.g. `cdf_cdm/CogniteDescribable/v1`) outside the primary view bucket.
 */
export function mergeAllNodeViewProps(
  node: CDFInstanceLike,
  primaryView: ViewReference
): Record<string, unknown> {
  const merged: Record<string, unknown> = {};

  if (node.properties) {
    for (const spaceBucket of Object.values(node.properties)) {
      if (!spaceBucket || typeof spaceBucket !== "object") continue;
      for (const viewBucket of Object.values(spaceBucket)) {
        if (viewBucket && typeof viewBucket === "object") {
          Object.assign(merged, viewBucket);
        }
      }
    }
  }

  const primaryProps = extractInstanceProps<Record<string, unknown>>(node, primaryView);
  return { ...merged, ...primaryProps };
}

// ============================================================================
// Instance Fetching
// ============================================================================

/**
 * Fetches instances from a CDF view
 *
 * CRITICAL GOTCHAS:
 * 1. View Source Array Wrapper: sources must be an array [{ source: {...} }]
 * 2. Property paths are arrays: property: ["status"], not property: "status"
 *
 * @example
 * ```typescript
 * const instances = await fetchInstancesFromView(sdk, {
 *   space: "my_space",
 *   externalId: "MyView",
 *   version: "v1"
 * });
 * ```
 */
export async function fetchInstancesFromView(
  sdk: CogniteClient,
  view: ViewReference,
  options: FetchInstancesOptions = {}
): Promise<CDFNode[]> {
  const { limit = 100, cursor, filter, sort, paginateAll = false } = options;

  const buildRequest = (
    pageCursor: string | undefined
  ): Parameters<typeof sdk.instances.list>[0] => {
    const request: Parameters<typeof sdk.instances.list>[0] = {
      instanceType: "node",
      sources: [
        {
          source: {
            type: "view",
            space: view.space,
            externalId: view.externalId,
            version: view.version,
          },
        },
      ],
      limit,
    };

    if (pageCursor) {
      request.cursor = pageCursor;
    }
    if (filter) {
      // Filter is passed as unknown to allow flexibility
      (request as Record<string, unknown>).filter = filter;
    }
    if (sort) {
      (request as Record<string, unknown>).sort = sort;
    }
    return request;
  };

  // Explicit cursor → single page (caller-managed pagination).
  if (cursor !== undefined || !paginateAll) {
    const response = await sdk.instances.list(buildRequest(cursor));
    return assertCDFNodes(response.items || []);
  }

  const items = await paginateInstancesList(async (pageCursor) => {
    const response = await sdk.instances.list(buildRequest(pageCursor));
    return { items: response.items || [], nextCursor: response.nextCursor };
  });
  return assertCDFNodes(items);
}

/**
 * Fetches instances from a view and unwraps their properties
 *
 * This is a convenience function that combines fetchInstancesFromView
 * and extractInstanceProps.
 *
 * @example
 * ```typescript
 * interface Equipment {
 *   name: string;
 *   status: string;
 *   manufacturer?: string;
 * }
 *
 * const equipment = await fetchAndUnwrapInstances<Equipment>(sdk, viewRef);
 * equipment.forEach(item => console.log(item.name, item.status));
 * ```
 */
export async function fetchAndUnwrapInstances<T extends Record<string, unknown>>(
  sdk: CogniteClient,
  view: ViewReference,
  options: FetchInstancesOptions = {}
): Promise<Array<T & { externalId: string; space: string }>> {
  const nodes = await fetchInstancesFromView(sdk, view, options);
  return nodes.map((node) => extractInstanceProps<T>(node, view));
}

// ============================================================================
// Instance Filtering
// ============================================================================

/**
 * Creates a filter for matching a property value
 *
 * @example
 * ```typescript
 * const filter = createEqualsFilter(['status'], 'active');
 * ```
 */
export function createEqualsFilter(property: string[], value: unknown): Record<string, unknown> {
  return {
    equals: { property, value },
  };
}

/**
 * Creates a filter for matching any of multiple values
 *
 * @example
 * ```typescript
 * const filter = createInFilter(['status'], ['active', 'pending']);
 * ```
 */
export function createInFilter(property: string[], values: unknown[]): Record<string, unknown> {
  return {
    in: { property, values },
  };
}

/**
 * Creates a range filter
 *
 * @example
 * ```typescript
 * const filter = createRangeFilter(['value'], { gte: 0, lt: 100 });
 * ```
 */
export function createRangeFilter(
  property: string[],
  range: { gte?: unknown; gt?: unknown; lte?: unknown; lt?: unknown }
): Record<string, unknown> {
  return {
    range: { property, ...range },
  };
}

/**
 * Combines filters with AND logic
 *
 * @example
 * ```typescript
 * const filter = createAndFilter([
 *   createEqualsFilter(['status'], 'active'),
 *   createRangeFilter(['value'], { gte: 0 }),
 * ]);
 * ```
 */
export function createAndFilter(filters: Record<string, unknown>[]): Record<string, unknown> {
  return { and: filters };
}

/**
 * Combines filters with OR logic
 */
export function createOrFilter(filters: Record<string, unknown>[]): Record<string, unknown> {
  return { or: filters };
}

// ============================================================================
// Exports
// ============================================================================

export {
  assertCDFNode,
  assertCDFNodes,
  isAnnotationEdge,
  isCDFNode,
  isEdgeWithEndNode,
  optionalCDFNodeAt,
} from "./type-guards";
export type { AnnotationEdge, CDFInstanceLike, CDFNode, EdgeWithEndNode } from "./type-guards";
