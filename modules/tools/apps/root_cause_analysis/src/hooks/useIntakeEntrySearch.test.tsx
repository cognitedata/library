import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import {
	executeIntakeEntrySearch,
	IntakeEntrySearchContext,
	type IntakeEntrySearchContextType,
	useIntakeEntrySearch,
} from "@/hooks/useIntakeEntrySearch";

function createWrapper(
	deps: IntakeEntrySearchContextType,
	queryClient?: QueryClient
): ComponentType<{ children: ReactNode }> {
	const client =
		queryClient ??
		new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
	return ({ children }) => (
		<QueryClientProvider client={client}>
			<IntakeEntrySearchContext.Provider value={deps}>
				{children}
			</IntakeEntrySearchContext.Provider>
		</QueryClientProvider>
	);
}

describe(useIntakeEntrySearch.name, () => {
	let mockExecuteSearch: ReturnType<typeof vi.fn>;
	let deps: IntakeEntrySearchContextType;

	beforeEach(() => {
		vi.useFakeTimers();
		mockExecuteSearch = vi.fn().mockResolvedValue({ results: [] });
		deps = {
			useCogniteSdk: () => ({ project: "test-project" }) as CogniteClient,
			executeIntakeEntrySearch:
				mockExecuteSearch as IntakeEntrySearchContextType["executeIntakeEntrySearch"],
		};
	});

	afterEach(() => {
		vi.useRealTimers();
		installAppConfig(createMockAppConfig());
	});

	it("debounces full asset search after input changes", async () => {
		const { result } = renderHook(() => useIntakeEntrySearch(), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.search("EM7850H");
		});

		expect(result.current.activeQuery).toBe("");
		expect(mockExecuteSearch).not.toHaveBeenCalled();

		await act(async () => {
			await vi.advanceTimersByTimeAsync(300);
		});

		expect(result.current.activeQuery).toBe("EM7850H");

		await act(async () => {
			await Promise.resolve();
		});

		expect(mockExecuteSearch).toHaveBeenCalledWith(
			expect.objectContaining({ project: "test-project" }),
			"EM7850H"
		);
	});

	it("clearSearch resets input and active query", () => {
		const { result } = renderHook(() => useIntakeEntrySearch(), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.search("pump");
			result.current.clearSearch();
		});

		expect(result.current.inputQuery).toBe("");
		expect(result.current.activeQuery).toBe("");
	});

	it("reads debounce, minQueryLength, and staleTime from config.limits", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({
				searchDebounceMs: 500,
				searchMinQueryLength: 4,
				searchStaleTimeMs: 45_000,
			})
		);
		const queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});

		const { result } = renderHook(() => useIntakeEntrySearch(), {
			wrapper: createWrapper(deps, queryClient),
		});

		expect(result.current.minQueryLength).toBe(4);

		// Below minQueryLength (3 < 4): should not schedule search
		act(() => {
			result.current.search("abc");
		});
		await act(async () => {
			await vi.advanceTimersByTimeAsync(600);
		});
		expect(result.current.activeQuery).toBe("");
		expect(mockExecuteSearch).not.toHaveBeenCalled();

		// Meets minQueryLength (4 >= 4): respects 500ms debounce
		act(() => {
			result.current.search("abcd");
		});
		await act(async () => {
			await vi.advanceTimersByTimeAsync(400);
		});
		expect(result.current.activeQuery).toBe("");

		await act(async () => {
			await vi.advanceTimersByTimeAsync(100);
		});
		expect(result.current.activeQuery).toBe("abcd");

		const query = queryClient
			.getQueryCache()
			.find({ queryKey: ["intake-entry-search", "abcd"] });
		expect(query?.observers[0]?.options.staleTime).toBe(45_000);
	});
});

describe(`${useIntakeEntrySearch.name} query failures`, () => {
	let mockExecuteSearch: ReturnType<typeof vi.fn>;
	let deps: IntakeEntrySearchContextType;

	beforeEach(() => {
		vi.useRealTimers();
		mockExecuteSearch = vi.fn().mockResolvedValue({ results: [] });
		deps = {
			useCogniteSdk: () => ({ project: "test-project" }) as CogniteClient,
			executeIntakeEntrySearch:
				mockExecuteSearch as IntakeEntrySearchContextType["executeIntakeEntrySearch"],
		};
	});

	afterEach(() => {
		vi.useFakeTimers();
	});

	it("surfaces partial failure when only asset search fails", async () => {
		mockExecuteSearch.mockResolvedValue({
			results: [
				{
					kind: "notification",
					notification: {
						space: "cdf_idm",
						externalId: "notif-1",
						title: "Alarm",
						description: "Details",
					},
				},
			],
			partialFailure: "assets",
		});

		const { result } = renderHook(() => useIntakeEntrySearch(), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.search("alarm");
		});

		await waitFor(() => {
			expect(result.current.partialSearchWarning).toMatch(
				/unable to check assets/i
			);
		});

		expect(result.current.results).toEqual([
			expect.objectContaining({ kind: "notification" }),
		]);
	});

	it("throws combined error when both searches fail", async () => {
		mockExecuteSearch.mockRejectedValue(
			new Error(
				"Unable to check assets and notifications. Assets: assets failed Notifications: notifications failed"
			)
		);

		const { result } = renderHook(() => useIntakeEntrySearch(), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.search("alarm");
		});

		await waitFor(() => {
			expect(result.current.error?.message).toMatch(
				/unable to check assets and notifications/i
			);
		});
	});
});

type ExecuteSearchOverrides = Required<
	NonNullable<Parameters<typeof executeIntakeEntrySearch>[2]>
>;

describe(executeIntakeEntrySearch.name, () => {
	const sdk = {} as CogniteClient;
	let mockSearchAssetsWithAnd: ReturnType<
		typeof vi.fn<ExecuteSearchOverrides["searchAssetsWithAnd"]>
	>;
	let mockSearchAssetsWithOr: ReturnType<
		typeof vi.fn<ExecuteSearchOverrides["searchAssetsWithOr"]>
	>;
	let mockSearchNotificationsByPrefix: ReturnType<
		typeof vi.fn<ExecuteSearchOverrides["searchNotificationsByPrefix"]>
	>;

	beforeEach(() => {
		mockSearchAssetsWithAnd = vi
			.fn<ExecuteSearchOverrides["searchAssetsWithAnd"]>()
			.mockResolvedValue([]);
		mockSearchAssetsWithOr = vi
			.fn<ExecuteSearchOverrides["searchAssetsWithOr"]>()
			.mockResolvedValue([]);
		mockSearchNotificationsByPrefix = vi
			.fn<ExecuteSearchOverrides["searchNotificationsByPrefix"]>()
			.mockResolvedValue([]);
	});

	it("falls back to OR asset search when both AND assets and prefix notifications are empty", async () => {
		mockSearchAssetsWithOr.mockResolvedValue([
			{
				space: "cdf_cdm",
				externalId: "pump-a",
				name: "Pump A",
				description: "",
			},
		]);

		const outcome = await executeIntakeEntrySearch(sdk, "pump seal", {
			searchAssetsWithAnd: mockSearchAssetsWithAnd,
			searchAssetsWithOr: mockSearchAssetsWithOr,
			searchNotificationsByPrefix: mockSearchNotificationsByPrefix,
		});

		expect(mockSearchAssetsWithAnd).toHaveBeenCalledWith(sdk, "pump seal");
		expect(mockSearchNotificationsByPrefix).toHaveBeenCalledWith(
			sdk,
			"pump seal"
		);
		expect(mockSearchAssetsWithOr).toHaveBeenCalledWith(sdk, "pump seal");
		expect(outcome.results).toEqual([
			expect.objectContaining({
				kind: "asset",
				asset: expect.objectContaining({ externalId: "pump-a" }),
			}),
		]);
	});

	it("does not fall back to OR asset search when prefix notifications match", async () => {
		mockSearchNotificationsByPrefix.mockResolvedValue([
			{
				space: "cdf_idm",
				externalId: "notification-4c9e0513",
				title: "Change transmitter",
				description: "",
			},
		]);

		const outcome = await executeIntakeEntrySearch(
			sdk,
			"notification-4c9e0513-8665-4c5e-8878-dca168bc880b",
			{
				searchAssetsWithAnd: mockSearchAssetsWithAnd,
				searchAssetsWithOr: mockSearchAssetsWithOr,
				searchNotificationsByPrefix: mockSearchNotificationsByPrefix,
			}
		);

		expect(mockSearchAssetsWithOr).not.toHaveBeenCalled();
		expect(outcome.results).toEqual([
			expect.objectContaining({ kind: "notification" }),
		]);
	});

	it("does not fall back to OR asset search when AND assets match", async () => {
		mockSearchAssetsWithAnd.mockResolvedValue([
			{
				space: "cdf_cdm",
				externalId: "c-501",
				name: "C-501",
				description: "Equipment C-501",
			},
		]);

		await executeIntakeEntrySearch(sdk, "c-501", {
			searchAssetsWithAnd: mockSearchAssetsWithAnd,
			searchAssetsWithOr: mockSearchAssetsWithOr,
			searchNotificationsByPrefix: mockSearchNotificationsByPrefix,
		});

		expect(mockSearchAssetsWithOr).not.toHaveBeenCalled();
	});
});
