/**
 * Shared DMS reads for saved summary file nodes (CogniteFile in getSummarySpace()).
 * Operation-summary tables, test-report tables, the baseline picker, and test-report
 * stats backfill use `instances.list` sorted by `CogniteFile.uploadedTime` descending
 * so cursor pagination is globally newest-first across all pages.
 */

import type {
	CogniteClient,
	FilterDefinition,
	NodeOrEdgeListRequestV3,
} from "@cognite/sdk";
import { getAppConfig } from "@/config/appConfig";
import { getInstanceQueryLimit, getSummarySpace } from "@/config/dataTypes";
import type { DataTypeName } from "@/types/operations";
import { VIEW_IDS } from "@/types/operations";
import { withCdfConcurrency } from "@/utils/cdfRequest";

/** `instances.list` request shape for summary file nodes (typed for Cognite JS SDK). */
export type SummaryInstanceListRequest = NodeOrEdgeListRequestV3;

export function getOperationSummaryExternalIdPrefix(): string {
	return getAppConfig().externalIdPrefixes.operationSummary;
}

export function getTestReportExternalIdPrefix(): string {
	return getAppConfig().externalIdPrefixes.testReport;
}

/** Table UI page size (single DMS list call per view). */
export function getSummaryListPageSize(): number {
	return getAppConfig().limits.summaryListPageSize;
}

/** Max operation summaries loaded for test picker / dropdown (bounded memory). */
export function getOperationSummaryPickerMax(): number {
	return getAppConfig().limits.operationSummaryPickerMax;
}

function fileView() {
	return VIEW_IDS.SUMMARY_OUTPUT_FILE;
}

/** Fixed order for `OPS:` bitmap line (must match save paths). */
export const SUMMARY_CONTENT_TYPE_BITMAP_ORDER: readonly DataTypeName[] = [
	"assets",
	"files",
	"work_orders",
	"time_series",
	"equipment",
];

/**
 * Leading line for CogniteFile `description` so `instances.list` can filter by
 * content type using `prefix` (scalar text; `containsAny` is not valid here).
 */
export function formatSummaryContentTypeBitmapLine(
	types: readonly DataTypeName[]
): string {
	const set = new Set(types);
	const bits = SUMMARY_CONTENT_TYPE_BITMAP_ORDER.map((t) =>
		set.has(t) ? "1" : "0"
	).join("");
	return `OPS:${bits}\n`;
}

const OPS_BITMAP_LINE_RE = /^OPS:[01]+\n/;

export function stripSummaryContentTypeBitmapLine(text: string): string {
	return text.replace(OPS_BITMAP_LINE_RE, "");
}

function summaryListSortPropertyPath(): [string, string, string] {
	const view = fileView();
	return [view.space, `${view.externalId}/${view.version}`, "uploadedTime"];
}

export type SummaryListVariant = "operation" | "test";

export interface SummaryServerListFilters {
	dateFilterEnabled: boolean;
	dateRange: { start: Date; end: Date } | null;
	contentTypeFilterEnabled: boolean;
	selectedContentTypes: DataTypeName[];
}

function externalIdPrefixForVariant(variant: SummaryListVariant): string {
	return variant === "operation"
		? getOperationSummaryExternalIdPrefix()
		: getTestReportExternalIdPrefix();
}

/** Stable key for React Query (server filter fingerprint). */
export function buildSummaryServerFilterFingerprint(
	filters: SummaryServerListFilters
): string {
	const parts: string[] = [];
	if (filters.dateFilterEnabled && filters.dateRange) {
		parts.push(
			"d",
			filters.dateRange.start.toISOString(),
			filters.dateRange.end.toISOString()
		);
	}
	if (filters.contentTypeFilterEnabled && filters.selectedContentTypes.length) {
		parts.push("c", [...filters.selectedContentTypes].sort().join(","));
	}
	return parts.length ? parts.join("|") : "none";
}

/**
 * Base filter: correct space + externalId prefix. The date filter matches the summary
 * period, which DMS cannot filter on, so it is applied client-side with the content types.
 * Content-type filtering is applied client-side after `instances.list` so legacy
 * rows (no `OPS:` line) still match using markdown / description heuristics.
 */
export function buildSummaryListFilter(
	variant: SummaryListVariant
): FilterDefinition {
	const and: FilterDefinition[] = [
		{
			equals: {
				property: ["node", "space"],
				value: getSummarySpace(),
			},
		},
		{
			prefix: {
				property: ["node", "externalId"],
				value: externalIdPrefixForVariant(variant),
			},
		},
	];

	return { and };
}

export function buildSummaryListRequest(params: {
	variant: SummaryListVariant;
	limit: number;
	cursor?: string;
	filters: SummaryServerListFilters;
}): SummaryInstanceListRequest {
	const viewId = fileView();
	return {
		instanceType: "node",
		sources: [
			{
				source: {
					type: "view",
					space: viewId.space,
					externalId: viewId.externalId,
					version: viewId.version,
				},
			},
		],
		filter: buildSummaryListFilter(params.variant),
		limit: params.limit,
		sort: [
			{
				property: [...summaryListSortPropertyPath()],
				direction: "descending",
				nullsFirst: false,
			},
		],
		...(params.cursor ? { cursor: params.cursor } : {}),
	};
}

const PICKER_EMPTY_FILTERS: SummaryServerListFilters = {
	dateFilterEnabled: false,
	dateRange: null,
	contentTypeFilterEnabled: false,
	selectedContentTypes: [],
};

/**
 * Load up to maxItems most recently created operation summaries for dropdowns (cursor chain, bounded).
 */
export async function fetchOperationSummariesForPicker(
	sdk: Pick<CogniteClient, "instances">,
	maxItems: number
): Promise<{ items: unknown[] }> {
	const out: unknown[] = [];
	let cursor: string | undefined;

	do {
		const take = Math.min(getInstanceQueryLimit(), maxItems - out.length);
		if (take <= 0) break;

		const req = buildSummaryListRequest({
			variant: "operation",
			limit: take,
			cursor,
			filters: PICKER_EMPTY_FILTERS,
		});
		const response = await withCdfConcurrency(() => sdk.instances.list(req));
		const batch = response.items ?? [];
		out.push(...batch);
		const rawNext = response.nextCursor;
		cursor =
			batch.length < take
				? undefined
				: typeof rawNext === "string" && rawNext.length > 0
					? rawNext
					: undefined;
	} while (cursor && out.length < maxItems);

	return { items: out };
}
