import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { CdfClientProvider } from "@/contexts/CdfClientContext";
import { createTestQueryClient } from "@/test-utils/wrappers";
import { useDefaultSummariesListPipeline } from "./useDefaultSummariesListPipeline";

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
				content: "# x",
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
	const queryClient = createTestQueryClient();
	function Wrapper({ children }: { children: ReactNode }) {
		return (
			<QueryClientProvider client={queryClient}>
				<CdfClientProvider>{children}</CdfClientProvider>
			</QueryClientProvider>
		);
	}
	return { queryClient, Wrapper };
}

describe("useDefaultSummariesListPipeline", () => {
	it("exposes list data, mutations, and filter toggles from real wiring", async () => {
		const list = vi
			.fn()
			.mockResolvedValue(listPageResponse([fileNode("ops_summary_pipe")]));
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultSummariesListPipeline(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.items.length).toBe(1);
		});
		expect(result.current.items[0]?.externalId).toBe("ops_summary_pipe");
		expect(result.current.deleteMutation.mutateAsync).toBeDefined();
		expect(result.current.dateFilterEnabled).toBe(false);

		act(() => {
			result.current.toggleDateFilter();
		});
		expect(result.current.dateFilterEnabled).toBe(true);
	});

	it("sets isError when the server list fails", async () => {
		const list = vi.fn().mockRejectedValue(new Error("CDF list failed"));
		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultSummariesListPipeline(), {
			wrapper: Wrapper,
		});

		await waitFor(() => {
			expect(result.current.isError).toBe(true);
		});
		expect(result.current.items).toHaveLength(0);
	});

	it("clearFilters resets pagination after navigating to next page", async () => {
		const page1Nodes = Array.from({ length: 15 }, (_, i) =>
			fileNode(`ops_summary_p${16 - i}`, 16 - i)
		);
		const page2Nodes = [fileNode("ops_summary_p1", 1)];
		const list = vi
			.fn()
			.mockResolvedValueOnce(listPageResponse(page1Nodes, "cursor-page-2"))
			.mockResolvedValueOnce(listPageResponse(page2Nodes))
			.mockResolvedValue(listPageResponse(page1Nodes, "cursor-page-2"));

		const { Wrapper } = setupWrapper({
			project: "p",
			instances: { list, delete: vi.fn(), upsert: vi.fn() },
			post: vi.fn(),
		});

		const { result } = renderHook(() => useDefaultSummariesListPipeline(), {
			wrapper: Wrapper,
		});

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_p16")
		);
		expect(result.current.hasNextPage).toBe(true);

		act(() => {
			result.current.goToNextPage();
		});

		await waitFor(() =>
			expect(result.current.items[0]?.externalId).toBe("ops_summary_p1")
		);
		expect(result.current.pageDisplay).toBe(2);

		act(() => {
			result.current.clearFilters();
		});

		expect(result.current.pageDisplay).toBe(1);
	});
});
