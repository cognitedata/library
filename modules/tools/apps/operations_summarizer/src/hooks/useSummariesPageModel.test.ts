/**
 * C12: Summaries page manual refresh must pass `{ throwOnError: true }` to refetch
 * so API failures surface the error state instead of green "Summaries refreshed".
 */

import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { CdfClientProvider } from "@/contexts/CdfClientContext";
import { NavigationProvider } from "@/contexts/NavigationContext";
import { OperationsProvider } from "@/contexts/OperationsSummarizerContext";
import {
	type SummariesPageModelDeps,
	SummariesPageModelDepsProvider,
	type SummariesRobustDownloadValue,
	type SummaryGenerationVmValue,
} from "@/contexts/SummariesPageModelDepsContext";
import type {
	SummariesListDeleteMutationRef,
	SummariesListPipelineValue,
} from "@/hooks/useDefaultSummariesListPipeline";
import { createTestQueryClient } from "@/test-utils/wrappers";

vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => null,
}));

import {
	UseSummariesPageClientContext,
	useSummariesPageModel,
} from "./useSummariesPageModel";

describe("C12: Summaries refresh surfaces errors instead of false success", () => {
	it("passes throwOnError: true to refetch and sets refreshError when refetch rejects", async () => {
		const refetch = vi.fn(async (options?: { throwOnError?: boolean }) => {
			const error = new Error("500 Internal Server Error");
			if (options?.throwOnError) {
				throw error;
			}
			return { status: "error", isError: true, error };
		});

		const deps: SummariesPageModelDeps = {
			useSummariesListPipeline: (): SummariesListPipelineValue => ({
				dateFilterEnabled: false,
				dateRange: null,
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
				setDateRange: vi.fn(),
				toggleContentType: vi.fn(),
				setSelectedContentTypes: vi.fn(),
				hasActiveFilters: false,
				toggleDateFilter: vi.fn(),
				toggleContentTypeFilter: vi.fn(),
				items: [],
				isLoading: false,
				isError: false,
				refetch: refetch as SummariesListPipelineValue["refetch"],
				pageDisplay: 1,
				hasNextPage: false,
				hasPreviousPage: false,
				goToNextPage: vi.fn(),
				goToPreviousPage: vi.fn(),
				deleteMutation: {
					mutateAsync: vi.fn().mockResolvedValue(true),
					isPending: false,
				} satisfies SummariesListDeleteMutationRef,
				clearFilters: vi.fn(),
			}),
			useSummaryGeneration: () =>
				({
					generate: vi.fn(),
					cancel: vi.fn(),
					progress: { status: "idle", message: "", progress: 0 },
					isGenerating: false,
					elapsedSeconds: 0,
					result: null,
					error: null,
					reset: vi.fn(),
					recoverFromError: vi.fn(),
					retryGeneration: vi.fn(),
					canRetry: false,
				}) satisfies SummaryGenerationVmValue,
			useSummariesRobustDownload: () =>
				({
					downloadPdf: vi.fn(),
					downloadMarkdown: vi.fn(),
					isDownloading: false,
					downloadError: null,
					lastFailedSummary: null,
					retryLastDownload: vi.fn(),
					clearError: vi.fn(),
					canRetry: false,
				}) satisfies SummariesRobustDownloadValue,
			downloadAsMarkdown: vi.fn(),
			downloadOperationSummaryPdfWithSignedUrlFirst: vi.fn(),
		};

		const queryClient = createTestQueryClient();
		function Wrapper({ children }: { children: ReactNode }) {
			return createElement(
				QueryClientProvider,
				{ client: queryClient },
				createElement(
					UseSummariesPageClientContext.Provider,
					{
						value: {
							useCdfClient: () => ({ sdk: null, isAuthLoading: false }),
						},
					},
					createElement(
						CdfClientProvider,
						null,
						createElement(
							NavigationProvider,
							null,
							createElement(
								OperationsProvider,
								null,
								createElement(SummariesPageModelDepsProvider, {
									deps,
									children,
								})
							)
						)
					)
				)
			);
		}

		const { result } = renderHook(() => useSummariesPageModel(), {
			wrapper: Wrapper,
		});

		await act(async () => {
			await result.current.enhancedRefresh();
		});

		expect(refetch).toHaveBeenCalledWith({ throwOnError: true });
		expect(result.current.refreshSuccess).toBe(false);
		expect(result.current.refreshError).toBe(true);
		expect(result.current.refreshMessage).not.toBe("Summaries refreshed");
	});

	it("does not expose dead isSaving, saveError, or deleteCandidate state (X05, X17)", () => {
		const deps: SummariesPageModelDeps = {
			useSummariesListPipeline: (): SummariesListPipelineValue => ({
				dateFilterEnabled: false,
				dateRange: null,
				contentTypeFilterEnabled: false,
				selectedContentTypes: [],
				setDateRange: vi.fn(),
				toggleContentType: vi.fn(),
				setSelectedContentTypes: vi.fn(),
				hasActiveFilters: false,
				toggleDateFilter: vi.fn(),
				toggleContentTypeFilter: vi.fn(),
				items: [],
				isLoading: false,
				isError: false,
				refetch: vi.fn() as SummariesListPipelineValue["refetch"],
				pageDisplay: 1,
				hasNextPage: false,
				hasPreviousPage: false,
				goToNextPage: vi.fn(),
				goToPreviousPage: vi.fn(),
				deleteMutation: {
					mutateAsync: vi.fn().mockResolvedValue(true),
					isPending: false,
				} satisfies SummariesListDeleteMutationRef,
				clearFilters: vi.fn(),
			}),
			useSummaryGeneration: () =>
				({
					generate: vi.fn(),
					cancel: vi.fn(),
					progress: { status: "idle", message: "", progress: 0 },
					isGenerating: false,
					elapsedSeconds: 0,
					result: null,
					error: null,
					reset: vi.fn(),
					recoverFromError: vi.fn(),
					retryGeneration: vi.fn(),
					canRetry: false,
				}) satisfies SummaryGenerationVmValue,
			useSummariesRobustDownload: () =>
				({
					downloadPdf: vi.fn(),
					downloadMarkdown: vi.fn(),
					isDownloading: false,
					downloadError: null,
					lastFailedSummary: null,
					retryLastDownload: vi.fn(),
					clearError: vi.fn(),
					canRetry: false,
				}) satisfies SummariesRobustDownloadValue,
			downloadAsMarkdown: vi.fn(),
			downloadOperationSummaryPdfWithSignedUrlFirst: vi.fn(),
		};

		const queryClient = createTestQueryClient();
		function Wrapper({ children }: { children: ReactNode }) {
			return createElement(
				QueryClientProvider,
				{ client: queryClient },
				createElement(
					UseSummariesPageClientContext.Provider,
					{
						value: {
							useCdfClient: () => ({ sdk: null, isAuthLoading: false }),
						},
					},
					createElement(
						CdfClientProvider,
						null,
						createElement(
							NavigationProvider,
							null,
							createElement(
								OperationsProvider,
								null,
								createElement(SummariesPageModelDepsProvider, {
									deps,
									children,
								})
							)
						)
					)
				)
			);
		}

		const { result } = renderHook(() => useSummariesPageModel(), {
			wrapper: Wrapper,
		});

		expect("isSaving" in result.current).toBe(false);
		expect("saveError" in result.current).toBe(false);
		expect("deleteCandidate" in result.current).toBe(false);
		expect("setDeleteCandidate" in result.current).toBe(false);
		expect("handleDeleteCancel" in result.current).toBe(false);
	});
});
