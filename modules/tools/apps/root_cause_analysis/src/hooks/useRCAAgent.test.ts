import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { type ComponentType, createElement, type ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	RCAAgentContext,
	type RCAAgentContextType,
	useRCAAgent,
} from "@/hooks/useRCAAgent";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";
import type { AssetSummary } from "@/types/asset";

const mockAsset: AssetSummary = {
	space: "test-space",
	externalId: "asset-1",
	name: "Pump 101",
};

const mockEvidence = createEmptyParsedEvidence();
const mockSdk = {} as CogniteClient;

describe(useRCAAgent.name, () => {
	let queryClient: QueryClient;
	let mockCallAgent: ReturnType<
		typeof vi.fn<RCAAgentContextType["callRcaAnalysisAgent"]>
	>;
	let mockCacheRCA: ReturnType<
		typeof vi.fn<(sessionKey: string, text: string) => void>
	>;
	let mockCommitSnapshot: ReturnType<
		typeof vi.fn<RCAAgentContextType["commitCauseMapSnapshot"]>
	>;
	let mockResetMap: ReturnType<
		typeof vi.fn<RCAAgentContextType["resetCauseMap"]>
	>;
	let navState: ReturnType<typeof createMockNavigation>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
		mockCallAgent = vi.fn();
		mockCacheRCA = vi.fn();
		mockCommitSnapshot = vi.fn();
		mockResetMap = vi.fn();
		navState = createMockNavigation({
			activeSessionKey: "session-1",
			rcaCache: {},
			cacheRCA: mockCacheRCA,
		});

		const contextValue: RCAAgentContextType = {
			useCogniteSdk: () => mockSdk,
			useNavigation: () => navState,
			callRcaAnalysisAgent: mockCallAgent,
			commitCauseMapSnapshot: mockCommitSnapshot,
			resetCauseMap: mockResetMap,
		};

		wrapper = ({ children }) =>
			createElement(
				QueryClientProvider,
				{ client: queryClient },
				createElement(
					RCAAgentContext.Provider,
					{ value: contextValue },
					children
				)
			);
	});

	it("skips calling the agent when cached RCA exists (use-cached)", async () => {
		navState = createMockNavigation({
			activeSessionKey: "session-1",
			rcaCache: { "session-1": "Cached RCA draft" },
			cacheRCA: mockCacheRCA,
		});

		const { result } = renderHook(
			() => useRCAAgent(mockAsset, mockEvidence, "High vibration", false),
			{ wrapper }
		);

		await waitFor(() => expect(result.current.isLoading).toBe(false));
		expect(result.current.rcaText).toBe("Cached RCA draft");
		expect(mockCallAgent).not.toHaveBeenCalled();
	});

	it("calls the agent once and returns the new text after run-fresh with refreshKey", async () => {
		mockCallAgent
			.mockResolvedValueOnce({
				text: "Initial RCA draft",
				conversation: [],
			})
			.mockResolvedValueOnce({
				text: "Fresh RCA draft",
				conversation: [],
			});

		const { result, rerender } = renderHook(
			({ refreshKey }: { refreshKey: number }) =>
				useRCAAgent(
					mockAsset,
					mockEvidence,
					"High vibration",
					false,
					refreshKey
				),
			{ wrapper, initialProps: { refreshKey: 0 } }
		);

		await waitFor(() =>
			expect(result.current.rcaText).toBe("Initial RCA draft")
		);
		expect(mockCallAgent).toHaveBeenCalledTimes(1);

		// Simulate run-fresh: clear in-memory RCA cache and bump refreshKey
		navState = createMockNavigation({
			activeSessionKey: "session-1",
			rcaCache: {},
			cacheRCA: mockCacheRCA,
		});
		mockCallAgent.mockClear();

		rerender({ refreshKey: 1 });

		await waitFor(() => expect(result.current.rcaText).toBe("Fresh RCA draft"));
		expect(mockCallAgent).toHaveBeenCalledTimes(1);
	});
});
