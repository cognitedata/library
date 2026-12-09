import type { CogniteClient } from "@cognite/sdk";
import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { createTestQueryClient } from "@/test-utils/wrappers";
import {
	UseSummariesCdfContext,
	useDeleteSummary,
	useOperationSummariesPicker,
	useSummaryListPage,
	useTestReportStatsStreaming,
} from "./useSummariesCdf";

const VIEW_KEY = "cdf_cdm/CogniteFile/v1";

function fileNode(extId: string, createdTime = 1) {
	return {
		instanceType: "node" as const,
		externalId: extId,
		space: "ops_summaries",
		createdTime,
		properties: {
			[VIEW_KEY]: {
				name: extId,
				content: "# x\nSimilarity Score: 80/100\nTotal Data: 5",
			},
		},
	};
}

function listPageResponse(items: unknown[], nextCursor?: string) {
	return { items, nextCursor };
}

function setupWrapper(sdk: object) {
	const queryClient = createTestQueryClient();
	function Wrapper({ children }: { children: ReactNode }) {
		return (
			<QueryClientProvider client={queryClient}>
				<UseSummariesCdfContext.Provider
					value={{
						useCdfClient: () => ({
							sdk: sdk as CogniteClient,
							isAuthLoading: false,
						}),
						withCdfConcurrency: (fn) => fn(),
					}}
				>
					{children}
				</UseSummariesCdfContext.Provider>
			</QueryClientProvider>
		);
	}
	return { Wrapper };
}

describe("useSummariesCdf hooks", () => {
	it("useSummaryListPage loads operation summaries sorted by createdTime descending", async () => {
		const list = vi
			.fn()
			.mockResolvedValue(listPageResponse([fileNode("ops_summary_a")]));
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: false,
						selectedContentTypes: [],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() => {
			expect(result.current.items.length).toBe(1);
		});
		expect(result.current.items[0]?.externalId).toBe("ops_summary_a");
		expect(result.current.hasNextPage).toBe(false);
		expect(list.mock.calls[0][0].sort).toEqual([
			{
				property: ["cdf_cdm", "CogniteFile/v1", "uploadedTime"],
				direction: "descending",
				nullsFirst: false,
			},
		]);
	});

	it("useSummaryListPage pages via server cursor and discards cursor on short final page", async () => {
		const list = vi
			.fn()
			.mockResolvedValueOnce(
				listPageResponse([fileNode("ops_summary_1", 2)], "cursor-2")
			)
			.mockResolvedValueOnce(
				listPageResponse([fileNode("ops_summary_2", 1)], undefined)
			);

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					pageSize: 1,
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: false,
						selectedContentTypes: [],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_1")
		);
		expect(result.current.hasNextPage).toBe(true);

		act(() => {
			result.current.goToNextPage();
		});

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_2")
		);
		expect(list).toHaveBeenCalledTimes(2);
	});

	it("useSummaryListPage fills filtered pages from multiple server batches", async () => {
		const VIEW_KEY = "cdf_cdm/CogniteFile/v1";

		function taggedFileNode(
			extId: string,
			description: string,
			createdTime: number
		) {
			return {
				instanceType: "node" as const,
				externalId: extId,
				space: "ops_summaries",
				createdTime,
				properties: {
					[VIEW_KEY]: { name: extId, description },
				},
			};
		}

		const list = vi
			.fn()
			.mockResolvedValueOnce(
				listPageResponse(
					[
						taggedFileNode("ops_summary_a", "OPS:10000\nAssets only", 5),
						taggedFileNode("ops_summary_skip", "OPS:01000\nFiles only", 4),
						taggedFileNode("ops_summary_skip2", "OPS:01000\nFiles only", 3),
					],
					"cursor-batch-2"
				)
			)
			.mockResolvedValueOnce(
				listPageResponse(
					[
						taggedFileNode("ops_summary_b", "OPS:10000\nAssets only", 2),
						taggedFileNode("ops_summary_c", "OPS:10000\nAssets only", 1),
					],
					undefined
				)
			);

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					pageSize: 3,
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: true,
						selectedContentTypes: ["assets"],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() => {
			expect(result.current.items).toHaveLength(3);
		});
		expect(result.current.items.map((s) => s.externalId)).toEqual([
			"ops_summary_a",
			"ops_summary_b",
			"ops_summary_c",
		]);
		expect(list).toHaveBeenCalledTimes(2);
	});

	it("useSummaryListPage filters by summary period client-side, end day inclusive (C09)", async () => {
		const list = vi
			.fn()
			.mockResolvedValue(
				listPageResponse([
					fileNode("ops_summary_2026-11-01_2026-11-24_2026-11-25_10_00_00_1"),
					fileNode("ops_summary_2026-10-01_2026-10-10_2026-11-25_10_00_00_2"),
				])
			);
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					serverFilters: {
						dateFilterEnabled: true,
						dateRange: {
							start: new Date(2026, 10, 24, 0, 0, 0, 0),
							end: new Date(2026, 10, 30, 23, 59, 59, 999),
						},
						contentTypeFilterEnabled: false,
						selectedContentTypes: [],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() => expect(result.current.items).toHaveLength(1));
		expect(result.current.items[0]?.externalId).toContain(
			"2026-11-01_2026-11-24"
		);
	});

	it("useOperationSummariesPicker maps and sorts", async () => {
		const list = vi
			.fn()
			.mockResolvedValue(
				listPageResponse([
					fileNode("ops_summary_old"),
					fileNode("ops_summary_new"),
				])
			);
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useOperationSummariesPicker(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.data?.length).toBe(2);
		});
		expect(list.mock.calls[0][0].sort).toEqual([
			{
				property: ["cdf_cdm", "CogniteFile/v1", "uploadedTime"],
				direction: "descending",
				nullsFirst: false,
			},
		]);
	});

	it("useSummaryListPage loads test reports with instances.list", async () => {
		const list = vi
			.fn()
			.mockResolvedValue(listPageResponse([fileNode("test_report_a")]));
		const query = vi.fn();
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, query, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "test",
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: false,
						selectedContentTypes: [],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() => {
			expect(result.current.items[0]?.externalId).toBe("test_report_a");
		});
		expect(list).toHaveBeenCalledTimes(1);
		expect(query).not.toHaveBeenCalled();
	});

	it("useSummaryListPage uses server nextCursor pagination beyond 1,000 rows (C16)", async () => {
		const list = vi
			.fn()
			.mockResolvedValueOnce(
				listPageResponse([fileNode("ops_summary_p1", 2000)], "cursor-page-2")
			)
			.mockResolvedValueOnce(
				listPageResponse([fileNode("ops_summary_p2", 1000)], "cursor-page-3")
			)
			.mockResolvedValueOnce(
				listPageResponse([fileNode("ops_summary_p3", 500)], undefined)
			);

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					pageSize: 1,
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: false,
						selectedContentTypes: [],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_p1")
		);
		expect(result.current.hasNextPage).toBe(true);
		expect(list.mock.calls[0][0].limit).toBe(1);
		expect(list.mock.calls[0][0].cursor).toBeUndefined();

		act(() => {
			result.current.goToNextPage();
		});

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_p2")
		);
		expect(list.mock.calls[1][0].cursor).toBe("cursor-page-2");

		act(() => {
			result.current.goToNextPage();
		});

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_p3")
		);
		expect(list.mock.calls[2][0].cursor).toBe("cursor-page-3");
		expect(result.current.hasNextPage).toBe(false);
	});

	it("useSummaryListPage does not leak stale overflow rows on Previous or Refetch (C16)", async () => {
		function taggedNode(extId: string, createdTime: number) {
			return {
				instanceType: "node" as const,
				externalId: extId,
				space: "ops_summaries",
				createdTime,
				properties: {
					[VIEW_KEY]: { name: extId, description: "OPS:10000\nAssets only" },
				},
			};
		}

		const list = vi
			.fn()
			.mockImplementation(async (req: { cursor?: string }) => {
				const cursor = req.cursor;
				if (!cursor) {
					// Page 0 batch returns 3 matching rows for pageSize=2, leaving 1 overflow row ("ops_overflow_1")
					return listPageResponse(
						[
							taggedNode("ops_p0_a", 5),
							taggedNode("ops_p0_b", 4),
							taggedNode("ops_overflow_1", 3),
						],
						"cursor-1"
					);
				}
				return listPageResponse([taggedNode("ops_p1_b", 2)], undefined);
			});

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					pageSize: 2,
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: true,
						selectedContentTypes: ["assets"],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() =>
			expect(result.current.items.map((s) => s.externalId)).toEqual([
				"ops_p0_a",
				"ops_p0_b",
			])
		);

		// Refetch on page 0 must NOT prepend the overflow row ("ops_overflow_1") onto page 0
		await act(async () => {
			await result.current.refetch();
		});

		await waitFor(() =>
			expect(result.current.items.map((s) => s.externalId)).toEqual([
				"ops_p0_a",
				"ops_p0_b",
			])
		);

		// Go to page 1 (gets overflow row + next server row), then Previous back to page 0
		act(() => {
			result.current.goToNextPage();
		});

		await waitFor(() =>
			expect(result.current.items.map((s) => s.externalId)).toEqual([
				"ops_overflow_1",
				"ops_p1_b",
			])
		);

		act(() => {
			result.current.goToPreviousPage();
		});

		await waitFor(() =>
			expect(result.current.items.map((s) => s.externalId)).toEqual([
				"ops_p0_a",
				"ops_p0_b",
			])
		);
	});

	it("useTestReportStatsStreaming reads the rollup node", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					instanceType: "node",
					externalId: "ops_summarizer_test_report_stats",
					space: "ops_summaries",
					properties: {
						[VIEW_KEY]: {
							sourceContext: JSON.stringify({
								totalTests: 2,
								averageScore: 80,
								excellentCount: 1,
								goodCount: 1,
								poorCount: 0,
								averageDataVolume: 4,
								totalScore: 160,
								totalVolume: 8,
							}),
						},
					},
				},
			],
		});
		const list = vi.fn();
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, retrieve, upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useTestReportStatsStreaming(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.data?.totalTests).toBe(2);
		});
		expect(list).not.toHaveBeenCalled();
	});

	it("useDeleteSummary calls instances.delete", async () => {
		const del = vi.fn().mockResolvedValue({});
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list: vi.fn(), delete: del, upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDeleteSummary(), {
			wrapper: Wrapper,
		});

		await act(async () => {
			await result.current.mutateAsync({
				externalId: "ops_summary_z",
				space: "ops_summaries",
				createdTime: 1,
				properties: {},
			});
		});

		expect(del).toHaveBeenCalled();
	});

	it("useDeleteSummary subtracts test-report stats when the rollup exists", async () => {
		const del = vi.fn().mockResolvedValue({});
		const upsert = vi.fn().mockResolvedValue({});
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					instanceType: "node",
					externalId: "ops_summarizer_test_report_stats",
					space: "ops_summaries",
					properties: {
						[VIEW_KEY]: {
							sourceContext: JSON.stringify({
								totalTests: 1,
								averageScore: 80,
								excellentCount: 0,
								goodCount: 1,
								poorCount: 0,
								averageDataVolume: 5,
								totalScore: 80,
								totalVolume: 5,
							}),
						},
					},
				},
			],
		});
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list: vi.fn(), delete: del, upsert, retrieve },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDeleteSummary(), {
			wrapper: Wrapper,
		});

		await act(async () => {
			await result.current.mutateAsync({
				externalId: "test_report_z",
				space: "ops_summaries",
				createdTime: 1,
				properties: {
					[VIEW_KEY]: {
						content: "Similarity Score: 80/100\nTotal Data: 5",
					},
				},
			});
		});

		expect(del).toHaveBeenCalled();
		expect(upsert).toHaveBeenCalled();
		const written = JSON.parse(
			(
				upsert.mock.calls[0][0] as {
					items: Array<{
						sources: Array<{ properties: { sourceContext: string } }>;
					}>;
				}
			).items[0].sources[0].properties.sourceContext
		) as { totalTests: number };
		expect(written.totalTests).toBe(0);
	});

	describe("useDeleteSummary partial failures", () => {
		const testReport = {
			externalId: "test_report_z",
			space: "ops_summaries",
			createdTime: 1,
			properties: {
				[VIEW_KEY]: { content: "Similarity Score: 80/100\nTotal Data: 5" },
			},
		};

		it("treats the delete as done when only the stats rollup fails", async () => {
			const del = vi.fn().mockResolvedValue({});
			const retrieve = vi
				.fn()
				.mockRejectedValue(Object.assign(new Error("boom"), { status: 500 }));
			const { Wrapper } = setupWrapper({
				project: "p",
				instances: { list: vi.fn(), delete: del, upsert: vi.fn(), retrieve },
				post: vi.fn(),
			});
			const { result } = renderHook(() => useDeleteSummary(), {
				wrapper: Wrapper,
			});

			let deleted: boolean | undefined;
			await act(async () => {
				deleted = await result.current.mutateAsync(testReport);
			});

			expect(deleted).toBe(true);
			expect(del).toHaveBeenCalledTimes(1);
			expect(retrieve).toHaveBeenCalled();
		});

		it("treats an already-deleted node as deleted and leaves the rollup alone", async () => {
			const del = vi
				.fn()
				.mockRejectedValue(Object.assign(new Error("gone"), { status: 404 }));
			const upsert = vi.fn();
			const retrieve = vi.fn();
			const { Wrapper } = setupWrapper({
				project: "p",
				instances: { list: vi.fn(), delete: del, upsert, retrieve },
				post: vi.fn(),
			});
			const { result } = renderHook(() => useDeleteSummary(), {
				wrapper: Wrapper,
			});

			let deleted: boolean | undefined;
			await act(async () => {
				deleted = await result.current.mutateAsync(testReport);
			});

			expect(deleted).toBe(true);
			expect(retrieve).not.toHaveBeenCalled();
			expect(upsert).not.toHaveBeenCalled();
		});
	});

	it("sets scanCapReached when filtered scan hits the record cap with more pages remaining (C10)", async () => {
		let callCount = 0;
		const list = vi.fn().mockImplementation(async () => {
			callCount += 1;
			return {
				items: Array.from({ length: 100 }, (_, i) => ({
					externalId: `ops_summary_2020-01-01_2020-01-02_${callCount}_${i}`,
					space: "ops_summaries",
					createdTime: 1000,
					properties: { [VIEW_KEY]: { description: "OPS:00001\nEquipment" } },
				})),
				nextCursor: `cursor-${callCount}`,
			};
		});
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn(), retrieve: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(
			() =>
				useSummaryListPage({
					variant: "operation",
					pageSize: 100,
					serverFilters: {
						dateFilterEnabled: false,
						dateRange: null,
						contentTypeFilterEnabled: true,
						selectedContentTypes: ["assets"],
					},
				}),
			{ wrapper: Wrapper }
		);

		await waitFor(() => expect(result.current.isLoading).toBe(false));
		expect(result.current.scanCapReached).toBe(true);
		expect(result.current.hasNextPage).toBe(true);
	});
});
