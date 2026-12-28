import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { type ComponentType, createElement, type ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useConfirmIfInvestigationProgress } from "@/hooks/useConfirmIfInvestigationProgress";
import { useNavigation } from "@/hooks/useNavigation";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";

// Provides controllable navigation state for hook unit test
vi.mock("@/hooks/useNavigation");

const mockUseNavigation = vi.mocked(useNavigation);

function createWrapper(): ComponentType<{ children: ReactNode }> {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	return ({ children }) =>
		createElement(QueryClientProvider, { client: queryClient }, children);
}

describe(useConfirmIfInvestigationProgress.name, () => {
	beforeEach(() => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: null,
				investigationEvidenceCache: {},
				rcaCache: {},
			})
		);
	});

	it("runs the action directly when there is no investigation progress", () => {
		const onAction = vi.fn();
		const { result } = renderHook(
			() => useConfirmIfInvestigationProgress(onAction),
			{ wrapper: createWrapper() }
		);

		act(() => {
			result.current.trigger();
		});

		expect(onAction).toHaveBeenCalledOnce();
		expect(result.current.confirmOpen).toBe(false);
	});

	it("asks for confirmation when investigation progress exists and runs action on confirm", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: "session-1",
				investigationEvidenceCache: {
					"session-1": createEmptyParsedEvidence(),
				},
				rcaCache: {},
			})
		);
		const onAction = vi.fn();
		const { result } = renderHook(
			() => useConfirmIfInvestigationProgress(onAction),
			{ wrapper: createWrapper() }
		);

		act(() => {
			result.current.trigger();
		});

		expect(onAction).not.toHaveBeenCalled();
		expect(result.current.confirmOpen).toBe(true);

		act(() => {
			result.current.confirm();
		});

		expect(result.current.confirmOpen).toBe(false);
		expect(onAction).toHaveBeenCalledOnce();
	});

	it("asks for confirmation when stored session has progress and memory caches are empty", async () => {
		const fetchStoredSession = vi.fn().mockResolvedValue({
			key: "session-1",
			meta: {
				assetSpace: "s",
				assetExternalId: "a",
				assetName: "Pump",
				problemDescription: "Leak",
			},
			updatedAt: Date.now(),
			evidence: {
				data: createEmptyParsedEvidence(),
				removed: {
					timeseries: [],
					events: [],
					files: [],
					notifications: [],
					workOrders: [],
					relatedAssets: [],
				},
			},
		});
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				activeSessionKey: "session-1",
				investigationEvidenceCache: {},
				rcaCache: {},
				fetchStoredSession,
			})
		);
		const onAction = vi.fn();
		const { result } = renderHook(
			() => useConfirmIfInvestigationProgress(onAction),
			{ wrapper: createWrapper() }
		);

		await waitFor(() => expect(fetchStoredSession).toHaveBeenCalled());

		act(() => {
			result.current.trigger();
		});

		await waitFor(() => expect(result.current.confirmOpen).toBe(true));
		expect(onAction).not.toHaveBeenCalled();
	});
});
