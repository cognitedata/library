/**
 * CDF Summary Hooks.
 * Server-side prefix filters + cursor pagination for lists; bounded picker for tests.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useMemo,
	useRef,
	useState,
} from "react";
import { getSummarySpace } from "@/config/dataTypes";
import { useCdfClient } from "@/contexts/CdfClientContext";
import { summaryInstanceMatchesContentTypes } from "@/hooks/useSummaryFilters";
import type { SummaryInstance } from "@/types/operations";
import { sortByCreatedTimeDesc } from "@/utils/array";
import { withCdfConcurrency } from "@/utils/cdfRequest";
import { logError } from "@/utils/errorHandling";
import {
	dedupeSummaryInstancesByNodeId,
	mapNodesToSummaryInstances,
} from "@/utils/summaryInstanceMapping";
import {
	collectFilteredSummaryPage,
	SUMMARY_LIST_OVERFLOW_CURSOR,
} from "@/utils/summaryListClientFilter";
import {
	buildSummaryListRequest,
	buildSummaryServerFilterFingerprint,
	fetchOperationSummariesForPicker,
	getOperationSummaryPickerMax,
	getSummaryListPageSize,
	getTestReportExternalIdPrefix,
	type SummaryListVariant,
	type SummaryServerListFilters,
} from "@/utils/summaryListQuery";
import { getSummaryPeriod, periodOverlaps } from "@/utils/summaryPeriod";
import {
	applyTestReportStatsDelta,
	readOrBackfillTestReportStats,
} from "@/utils/testReportStatsRollup";
import { scoreVolumeFromSummary } from "@/utils/testReportStatsStreaming";
import { CDF_QUERY_KEYS } from "./cdfQueryKeys";

type UseSummariesCdfDeps = {
	useCdfClient: typeof useCdfClient;
	withCdfConcurrency: typeof withCdfConcurrency;
};

const defaultSummariesCdfDeps: UseSummariesCdfDeps = {
	useCdfClient,
	withCdfConcurrency,
};

export const UseSummariesCdfContext = createContext<UseSummariesCdfDeps>(
	defaultSummariesCdfDeps
);

function useSummariesCdfDeps(): UseSummariesCdfDeps {
	return useContext(UseSummariesCdfContext);
}

function queryErrorToError(err: unknown): Error | null {
	if (err == null) return null;
	if (err instanceof Error) return err;
	return new Error(String(err));
}

// ============================================================
// Paged summary list (single DMS page per view)
// ============================================================

export type { SummaryServerListFilters };

/** Max records scanned per filtered page fill before yielding a cursor to the next page. */
const FILTERED_SCAN_RECORD_CAP = 1000;

export interface UseSummaryListPageOptions {
	variant: SummaryListVariant;
	pageSize?: number;
	serverFilters: SummaryServerListFilters;
}

export interface UseSummaryListPageResult {
	items: SummaryInstance[];
	nextCursor: string | undefined;
	scanCapReached: boolean;
	isLoading: boolean;
	isFetching: boolean;
	isError: boolean;
	error: Error | null;
	refetch: (options?: { throwOnError?: boolean }) => Promise<unknown>;
	pageIndex: number;
	pageDisplay: number;
	hasNextPage: boolean;
	hasPreviousPage: boolean;
	goToNextPage: () => void;
	goToPreviousPage: () => void;
	resetPagination: () => void;
}

/**
 * Cursor-based server pagination for operation or test summary tables.
 */
export function useSummaryListPage(
	options: UseSummaryListPageOptions
): UseSummaryListPageResult {
	const {
		variant,
		pageSize = getSummaryListPageSize(),
		serverFilters,
	} = options;
	const { useCdfClient: useClient, withCdfConcurrency } = useSummariesCdfDeps();
	const { sdk, isAuthLoading } = useClient();

	const filterFingerprint = useMemo(
		() => buildSummaryServerFilterFingerprint(serverFilters),
		[serverFilters]
	);

	const [pagination, setPagination] = useState<{
		pageIndex: number;
		cursors: (string | undefined)[];
	}>({ pageIndex: 0, cursors: [undefined] });

	/** Per-page overflow matches carried from page N-1 to page N when client-side filters are active. */
	const overflowByPageRef = useRef<Map<number, SummaryInstance[]>>(new Map());

	// biome-ignore lint/correctness/useExhaustiveDependencies: reset cursors when filters, variant, or page size change (effect body intentionally constant).
	useEffect(() => {
		overflowByPageRef.current.clear();
		setPagination({ pageIndex: 0, cursors: [undefined] });
	}, [filterFingerprint, variant, pageSize]);

	const cursorForPage = pagination.cursors[pagination.pageIndex] ?? undefined;
	const cursorKey =
		cursorForPage === SUMMARY_LIST_OVERFLOW_CURSOR
			? `${SUMMARY_LIST_OVERFLOW_CURSOR}:${pagination.pageIndex}`
			: (cursorForPage ?? "start");

	const query = useQuery({
		queryKey: CDF_QUERY_KEYS.summariesPage(
			variant,
			filterFingerprint,
			pageSize,
			cursorKey
		),
		queryFn: async () => {
			if (!sdk) throw new Error("SDK not available");

			const fetchServerPage = async (
				cursor: string | undefined
			): Promise<{
				items: SummaryInstance[];
				nextCursor: string | undefined;
				usedListApi: boolean;
				rawCount: number;
			}> => {
				const req = buildSummaryListRequest({
					variant,
					limit: pageSize,
					cursor,
					filters: serverFilters,
				});
				const response = await withCdfConcurrency(() =>
					sdk.instances.list(req)
				);
				const rawItems = response.items ?? [];
				const rawNext = response.nextCursor;
				// instances.list can return a cursor even on the final page. Discard it when
				// fewer raw SDK items than the limit were returned — there is nothing left to fetch.
				const nextCursor =
					rawItems.length < pageSize
						? undefined
						: typeof rawNext === "string" && rawNext.length > 0
							? rawNext
							: undefined;
				return {
					items: mapNodesToSummaryInstances(rawItems),
					nextCursor,
					usedListApi: true,
					rawCount: rawItems.length,
				};
			};

			// Content type is free-form metadata (`metadata.contentTypes`) and an OPS: bitmap
			// in CogniteFile description. The view has no filterable content-type property,
			// and legacy rows match only via description heuristics, so this stays a bounded client scan.
			// The date filter matches the summary period (parsed from the external id), also client-side.
			const contentTypeFilterActive =
				serverFilters.contentTypeFilterEnabled &&
				serverFilters.selectedContentTypes.length > 0;
			const dateRange = serverFilters.dateFilterEnabled
				? serverFilters.dateRange
				: null;

			if (!contentTypeFilterActive && !dateRange) {
				const { items, nextCursor } = await fetchServerPage(cursorForPage);
				return {
					items: dedupeSummaryInstancesByNodeId(items),
					nextCursor,
					scanCapReached: false,
				};
			}

			const overflow =
				pagination.pageIndex === 0
					? []
					: (overflowByPageRef.current.get(pagination.pageIndex) ?? []);
			const maxExtraFetches = Math.max(
				0,
				Math.min(
					10,
					Math.ceil(FILTERED_SCAN_RECORD_CAP / Math.max(1, pageSize)) - 1
				)
			);

			const collected = await collectFilteredSummaryPage({
				pageSize,
				serverCursor: cursorForPage,
				overflow,
				maxExtraFetches,
				fetchPage: fetchServerPage,
				matches: (summary) =>
					(!contentTypeFilterActive ||
						summaryInstanceMatchesContentTypes(
							summary,
							serverFilters.selectedContentTypes
						)) &&
					(!dateRange || periodOverlaps(getSummaryPeriod(summary), dateRange)),
			});

			overflowByPageRef.current.set(
				pagination.pageIndex + 1,
				collected.overflow
			);

			const scanCapReached =
				collected.nextCursor !== undefined &&
				collected.nextCursor !== SUMMARY_LIST_OVERFLOW_CURSOR &&
				collected.items.length < pageSize;

			return {
				items: dedupeSummaryInstancesByNodeId(collected.items),
				nextCursor: collected.nextCursor,
				scanCapReached,
			};
		},
		enabled: !!sdk && !isAuthLoading,
		staleTime: 2 * 60 * 1000,
	});

	const goToNextPage = useCallback(() => {
		const nc = query.data?.nextCursor;
		if (!nc) return;
		setPagination((prev) => ({
			pageIndex: prev.pageIndex + 1,
			cursors: [...prev.cursors.slice(0, prev.pageIndex + 1), nc],
		}));
	}, [query.data?.nextCursor]);

	const goToPreviousPage = useCallback(() => {
		setPagination((prev) => {
			const targetPage = Math.max(0, prev.pageIndex - 1);
			for (const page of overflowByPageRef.current.keys()) {
				if (page > targetPage) {
					overflowByPageRef.current.delete(page);
				}
			}
			return {
				...prev,
				pageIndex: targetPage,
			};
		});
	}, []);

	const resetPagination = useCallback(() => {
		overflowByPageRef.current.clear();
		setPagination({ pageIndex: 0, cursors: [undefined] });
	}, []);

	const refetch = useCallback(
		(refetchOptions?: { throwOnError?: boolean }) => {
			for (const page of overflowByPageRef.current.keys()) {
				if (page > pagination.pageIndex) {
					overflowByPageRef.current.delete(page);
				}
			}
			if (pagination.pageIndex === 0) {
				overflowByPageRef.current.clear();
			}
			return query.refetch(refetchOptions);
		},
		[pagination.pageIndex, query.refetch]
	);

	const items = query.data?.items ?? [];
	const nextCursor = query.data?.nextCursor;
	const scanCapReached = query.data?.scanCapReached ?? false;

	return {
		items,
		nextCursor,
		scanCapReached,
		isLoading: query.isLoading,
		isFetching: query.isFetching,
		isError: query.isError,
		error: queryErrorToError(query.error),
		refetch,
		pageIndex: pagination.pageIndex,
		pageDisplay: pagination.pageIndex + 1,
		hasNextPage: !!nextCursor,
		hasPreviousPage: pagination.pageIndex > 0,
		goToNextPage,
		goToPreviousPage,
		resetPagination,
	};
}

// ============================================================
// Operation summaries picker (bounded)
// ============================================================

export function useOperationSummariesPicker() {
	const { useCdfClient: useClient } = useSummariesCdfDeps();
	const { sdk, isAuthLoading } = useClient();

	return useQuery({
		queryKey: CDF_QUERY_KEYS.summariesPicker(),
		queryFn: async () => {
			if (!sdk) throw new Error("SDK not available");
			const { items } = await fetchOperationSummariesForPicker(
				sdk,
				getOperationSummaryPickerMax()
			);
			return dedupeSummaryInstancesByNodeId(
				sortByCreatedTimeDesc(mapNodesToSummaryInstances(items))
			);
		},
		enabled: !!sdk && !isAuthLoading,
		staleTime: 2 * 60 * 1000,
	});
}

// ============================================================
// Streaming test report stats (dashboard / history headers)
// ============================================================

export function useTestReportStatsStreaming() {
	const { useCdfClient: useClient } = useSummariesCdfDeps();
	const { sdk, isAuthLoading } = useClient();

	return useQuery({
		queryKey: CDF_QUERY_KEYS.testReportStatsStreaming(),
		queryFn: async () => {
			if (!sdk) throw new Error("SDK not available");
			return readOrBackfillTestReportStats(sdk);
		},
		enabled: !!sdk && !isAuthLoading,
		staleTime: 2 * 60 * 1000,
	});
}

// ============================================================
// Mutations
// ============================================================

function isNodeNotFoundError(error: unknown): boolean {
	if (typeof error !== "object" || error === null) return false;
	return (error as { status?: unknown }).status === 404;
}

/**
 * Hook to delete a summary
 */
export function useDeleteSummary() {
	const { useCdfClient: useClient, withCdfConcurrency } = useSummariesCdfDeps();
	const { sdk } = useClient();
	const queryClient = useQueryClient();

	return useMutation({
		mutationFn: async (summary: SummaryInstance) => {
			if (!sdk) throw new Error("SDK not available");

			const isTestReport = summary.externalId.startsWith(
				getTestReportExternalIdPrefix()
			);
			const contribution = isTestReport
				? scoreVolumeFromSummary(summary)
				: null;

			try {
				await withCdfConcurrency(
					() =>
						sdk.instances.delete([
							{
								instanceType: "node",
								space: summary.space || getSummarySpace(),
								externalId: summary.externalId,
							},
						]),
					{ delete: true }
				);
			} catch (error: unknown) {
				// Already deleted (e.g. a retry): done. The rollup was handled on the first attempt.
				if (isNodeNotFoundError(error)) return true;
				throw error;
			}

			// The node is gone; a rollup failure must not turn the delete into a failure.
			if (contribution) {
				try {
					await applyTestReportStatsDelta(sdk, {
						score: contribution.score,
						volume: contribution.volume,
						direction: "remove",
					});
				} catch (error: unknown) {
					logError(error, "Update test report stats after delete");
				}
			}

			return true;
		},
		onSuccess: () => {
			queryClient.invalidateQueries({ queryKey: CDF_QUERY_KEYS.summaries });
		},
	});
}
