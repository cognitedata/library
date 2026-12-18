import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	StartDataRetrievalViewModelContext,
	type StartDataRetrievalViewModelContextType,
	useStartDataRetrievalViewModel,
} from "@/hooks/useStartDataRetrievalViewModel";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
} from "@/services/investigationSessionStore";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { defined } from "@/test/defined";

const selectedAsset = {
	space: "cdf_cdm",
	externalId: "pump-1",
	name: "Pump 1",
};
const problemDescription = "High vibration";
const sessionKey = defined(
	buildInvestigationSessionKey({
		assetSpace: selectedAsset.space,
		assetExternalId: selectedAsset.externalId,
		problemDescription,
	})
);

describe(useStartDataRetrievalViewModel.name, () => {
	let mockUseNavigation: ReturnType<
		typeof vi.fn<StartDataRetrievalViewModelContextType["useNavigation"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockUseNavigation = vi.fn(() =>
			createMockNavigation({ activeSessionKey: sessionKey })
		);
		const mockContext: StartDataRetrievalViewModelContextType = {
			useNavigation: mockUseNavigation,
		};
		const queryClient = createTestQueryClient();
		wrapper = ({ children }) => (
			<QueryClientProvider client={queryClient}>
				<StartDataRetrievalViewModelContext.Provider value={mockContext}>
					{children}
				</StartDataRetrievalViewModelContext.Provider>
			</QueryClientProvider>
		);
	});

	it("reports checking store while stored session lookup is pending and no memory cache exists", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: sessionKey,
				activeFlow: "investigation",
				fetchStoredSession: vi.fn(
					(): Promise<InvestigationSessionRecord | null> =>
						new Promise(() => {})
				),
			})
		);

		const { result } = renderHook(() => useStartDataRetrievalViewModel(), {
			wrapper,
		});

		expect(mockUseNavigation).toHaveBeenCalled();
		expect(result.current.isCheckingStore).toBe(true);
		expect(result.current.showCachedMenu).toBe(false);
		expect(result.current.cacheAgeIso).toBeNull();
	});

	it("hides cached menu when stored session has no evidence", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: sessionKey,
				activeFlow: "investigation",
				fetchStoredSession: vi.fn(async () => null),
			})
		);

		const { result } = renderHook(() => useStartDataRetrievalViewModel(), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.isCheckingStore).toBe(false);
		});
		expect(result.current.showCachedMenu).toBe(false);
		expect(result.current.cacheAgeIso).toBeNull();
	});

	it("shows cached menu and exposes cache age when stored evidence exists", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: sessionKey,
				activeFlow: "investigation",
				fetchStoredSession: vi.fn(async () =>
					createStoredSessionWithEvidence()
				),
			})
		);

		const { result } = renderHook(() => useStartDataRetrievalViewModel(), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.showCachedMenu).toBe(true);
		});
		expect(result.current.isCheckingStore).toBe(false);
		expect(result.current.cacheAgeIso).toBe("2026-07-01T12:00:00.000Z");
		expect(result.current.cacheAgeLabel).toBeTruthy();
	});

	it("shows cached menu immediately when evidence is cached in memory", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: sessionKey,
				activeFlow: "investigation",
				investigationEvidenceCache: {
					[sessionKey]: createEmptyParsedEvidence(),
				},
				fetchStoredSession: vi.fn(
					(): Promise<InvestigationSessionRecord | null> =>
						new Promise(() => {})
				),
			})
		);

		const { result } = renderHook(() => useStartDataRetrievalViewModel(), {
			wrapper,
		});

		expect(result.current.isCheckingStore).toBe(false);
		expect(result.current.showCachedMenu).toBe(true);
		expect(result.current.cacheAgeIso).not.toBeNull();
	});

	it("invokes beginDataRetrieval with run-fresh and use-cached callbacks", async () => {
		const beginDataRetrieval = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: sessionKey,
				activeFlow: "investigation",
				beginDataRetrieval,
				fetchStoredSession: vi.fn(async () => null),
			})
		);

		const { result } = renderHook(() => useStartDataRetrievalViewModel(), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.isCheckingStore).toBe(false);
		});

		act(() => {
			result.current.handleRunFresh();
			result.current.handleUseCached();
		});

		expect(beginDataRetrieval).toHaveBeenNthCalledWith(1, "run-fresh");
		expect(beginDataRetrieval).toHaveBeenNthCalledWith(2, "use-cached");
	});
});

function createStoredSessionWithEvidence(): InvestigationSessionRecord {
	return {
		key: sessionKey,
		schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
		meta: {
			assetSpace: selectedAsset.space,
			assetExternalId: selectedAsset.externalId,
			problemDescription,
			assetName: selectedAsset.name,
			savedAt: "2026-07-01T12:00:00.000Z",
			lastAccessedAt: "2026-07-01T12:00:00.000Z",
		},
		evidence: {
			data: createEmptyParsedEvidence(),
			removed: {
				files: [],
				timeSeries: [],
				workOrders: [],
				notifications: [],
				assets: [],
			},
			completedAt: "2026-07-01T12:00:00.000Z",
		},
	};
}
