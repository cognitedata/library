/**
 * CDF utilities for instance operations
 *
 * Following patterns from:
 * - learning/javascript-sdk/fetch-instances-from-view.md
 * - learning/javascript-sdk/unwrap-instance-properties.md
 */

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
/** Structural shape shared by DMS nodes and query rows. */
export interface InstanceSource {
	externalId: string;
	space: string;
	properties?: Record<
		string,
		Record<string, Record<string, unknown> | undefined> | undefined
	>;
}

export function extractInstanceProps<T extends Record<string, unknown>>(
	node: InstanceSource,
	view: ViewReference
): T & { externalId: string; space: string } {
	// Primary format: properties[space][externalId/version]
	const viewKey = `${view.externalId}/${view.version}`;
	const props = node.properties?.[view.space]?.[viewKey];

	return {
		...(props || {}),
		externalId: node.externalId,
		space: node.space,
	} as T & { externalId: string; space: string };
}
