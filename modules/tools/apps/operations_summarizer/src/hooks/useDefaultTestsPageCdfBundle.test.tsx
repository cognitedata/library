import { renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { createQueryWithCdfWrapper } from "@/test-utils/wrappers";
import { useDefaultTestsPageCdfBundle } from "./useDefaultTestsPageCdfBundle";

const VIEW_KEY = "cdf_cdm/CogniteFile/v1";

function testReportNode(extId: string) {
	return {
		instanceType: "node" as const,
		externalId: extId,
		space: "ops_summaries",
		createdTime: 1,
		properties: {
			[VIEW_KEY]: {
				name: extId,
				content: "# Report\nSimilarity Score: 75/100\nTotal Data: 3",
			},
		},
	};
}

function opsSummaryNode(extId: string) {
	return {
		instanceType: "node" as const,
		externalId: extId,
		space: "ops_summaries",
		createdTime: 2,
		properties: {
			[VIEW_KEY]: {
				name: extId,
				content: "# Summary",
			},
		},
	};
}

function listPageResponse(items: unknown[], nextCursor?: string) {
	return { items, nextCursor };
}

// Host SDK reads the Fusion shell client. Tests stub useCogniteSdk because there is no shell in jsdom.
// Stub the Fusion host so unit tests do not boot the real App SDK.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: vi.fn(),
}));

import { useCogniteSdk } from "@cognite/app-sdk/react";

function setupWrapper(sdk: object) {
	vi.mocked(useCogniteSdk).mockReturnValue(
		sdk as ReturnType<typeof useCogniteSdk>
	);
	return createQueryWithCdfWrapper();
}

describe("useDefaultTestsPageCdfBundle", () => {
	beforeEach(() => {
		vi.mocked(useCogniteSdk).mockReset();
	});

	it("reflects loading state before list resolves", () => {
		const neverResolve = new Promise<never>(() => {});
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: {
				list: vi.fn().mockReturnValue(neverResolve),
				query: vi.fn().mockReturnValue(neverResolve),
				delete: vi.fn(),
				upsert: vi.fn(),
			},
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultTestsPageCdfBundle(), {
			wrapper: Wrapper,
		});

		expect(result.current.testReportsLoading).toBe(true);
	});

	it("sets isTestReportsError when the list call fails", async () => {
		const list = vi.fn().mockRejectedValue(new Error("list failed"));
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: {
				list,
				retrieve: vi.fn().mockResolvedValue({ items: [] }),
				delete: vi.fn(),
				upsert: vi.fn(),
			},
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultTestsPageCdfBundle(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.isTestReportsError).toBe(true);
		});
		expect(result.current.testReports).toHaveLength(0);
	});

	it("wires test reports list, summaries picker, stats, and delete mutation", async () => {
		const list = vi.fn().mockImplementation((request: unknown) => {
			const serialized = JSON.stringify(request);
			const items = serialized.includes("test_report_")
				? [testReportNode("test_report_bundle_1")]
				: [opsSummaryNode("ops_summary_bundle")];
			return Promise.resolve(listPageResponse(items));
		});

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: {
				list,
				retrieve: vi.fn().mockResolvedValue({ items: [] }),
				delete: vi.fn(),
				upsert: vi.fn(),
			},
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultTestsPageCdfBundle(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.testReports.length).toBe(1);
		});
		await waitFor(() => {
			expect(result.current.summaries.length).toBe(1);
		});
		await waitFor(() => {
			expect(result.current.streamedTestStats?.totalTests).toBe(1);
		});

		expect(result.current.testReports[0]?.externalId).toBe(
			"test_report_bundle_1"
		);
		expect(result.current.summaries[0]?.externalId).toBe("ops_summary_bundle");
		expect(result.current.streamedTestStats?.averageScore).toBe(75);
		expect(result.current.deleteMutation.mutateAsync).toBeDefined();
		expect(result.current.testReportsLoading).toBe(false);
		expect(result.current.summariesPickerLoading).toBe(false);
		expect(result.current.testStatsLoading).toBe(false);
	});
});
