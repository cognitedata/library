import "fake-indexeddb/auto";

import type { CogniteClient } from "@cognite/sdk";
import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { NavigationProvider } from "@/contexts/NavigationProvider";
import {
	AgentWorkflowBarViewModelContext,
	type AgentWorkflowBarViewModelContextType,
	useAgentWorkflowBarViewModel,
} from "@/hooks/useAgentWorkflowBarViewModel";
import { useNavigation } from "@/hooks/useNavigation";
import {
	NavigationSessionPersistenceContext,
	type NavigationSessionPersistenceContextType,
} from "@/hooks/useNavigationSessionPersistence";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	getSession,
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
	resetInvestigationDbForTests,
	upsertEvidenceLayer,
	upsertRcaLayer,
} from "@/services/investigationSessionStore";
import {
	buildNavigationSessionStorageKey,
	clearNavigationSnapshot,
	createNavigationSnapshot,
	loadNavigationSnapshot,
	saveNavigationSnapshot,
} from "@/services/navigationSessionStore";
import { resetCauseMap } from "@/stores/causeMapStore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { defined } from "@/test/defined";
import { EMPTY_REMOVED_EVIDENCE } from "@/utils/curateEvidence";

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

describe(useAgentWorkflowBarViewModel.name, () => {
	let mockUseNavigation: ReturnType<
		typeof vi.fn<AgentWorkflowBarViewModelContextType["useNavigation"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockUseNavigation = vi.fn(() => createMockNavigation());
		const mockContext: AgentWorkflowBarViewModelContextType = {
			useNavigation: mockUseNavigation,
		};
		const queryClient = createTestQueryClient();
		wrapper = ({ children }) => (
			<QueryClientProvider client={queryClient}>
				<AgentWorkflowBarViewModelContext.Provider value={mockContext}>
					{children}
				</AgentWorkflowBarViewModelContext.Provider>
			</QueryClientProvider>
		);
	});

	it("returns isVisible false when activeFlow is not investigation", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: null,
				currentPage: "equipment-overview",
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(mockUseNavigation).toHaveBeenCalled();
		expect(result.current.isVisible).toBe(false);
	});

	it("computes current step index and progress for analysis-rca without RCA draft", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				currentPage: "analysis-rca",
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(result.current.isVisible).toBe(true);
		expect(result.current.currentStepIndex).toBe(2);
		expect(result.current.maxReachableIndex).toBe(2);
		expect(result.current.progressValue).toBe(3);
		expect(result.current.progressPercent).toBe(75);
		expect(result.current.isStepNavigable(2)).toBe(true);
		expect(result.current.isStepNavigable(3)).toBe(false);
	});

	it("enables report export step after stored session with RCA resolves", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				currentPage: "analysis-rca",
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {
					[sessionKey]: createEmptyParsedEvidence(),
				},
				fetchStoredSession: vi.fn(async () =>
					createStoredSessionWithEvidenceAndRca()
				),
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.maxReachableIndex).toBe(3);
		});
		expect(result.current.progressValue).toBe(4);
		expect(result.current.progressPercent).toBe(100);
		expect(result.current.isStepNavigable(3)).toBe(true);
	});

	it("hydrates stored evidence and RCA on forward jump before navigating", async () => {
		const navigate = vi.fn();
		const loadEvidenceFromStore = vi.fn(async () => true);
		const loadRcaFromStore = vi.fn(async () => true);

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				currentPage: "equipment-overview",
				activeSessionKey: sessionKey,
				navigate,
				loadEvidenceFromStore,
				loadRcaFromStore,
				fetchStoredSession: vi.fn(async () =>
					createStoredSessionWithEvidenceAndRca()
				),
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.isStepNavigable(2)).toBe(true);
		});

		await act(async () => {
			await result.current.handleStepClick("analysis-rca", 2);
		});

		expect(loadEvidenceFromStore).toHaveBeenCalledOnce();
		expect(loadRcaFromStore).toHaveBeenCalledOnce();
		expect(navigate).toHaveBeenCalledWith("analysis-rca");
	});

	it("ignores clicks on unreachable steps", async () => {
		const navigate = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				currentPage: "equipment-overview",
				activeSessionKey: sessionKey,
				navigate,
				fetchStoredSession: vi.fn(async () => null),
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		await waitFor(() => {
			expect(result.current.storedLayersResolved).toBe(true);
		});

		await act(async () => {
			await result.current.handleStepClick("report-generation", 3);
		});

		expect(navigate).not.toHaveBeenCalled();
	});

	it("manages reset dialog open state and confirms reset", () => {
		const resetFlow = vi.fn();
		const clearEvidenceAndRcaLayers = vi.fn(async () => undefined);
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				resetFlow,
				clearEvidenceAndRcaLayers,
			})
		);

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(result.current.isResetDialogOpen).toBe(false);

		act(() => {
			result.current.openResetDialog();
		});
		expect(result.current.isResetDialogOpen).toBe(true);

		act(() => {
			result.current.confirmReset();
		});
		expect(result.current.isResetDialogOpen).toBe(false);
		expect(clearEvidenceAndRcaLayers).toHaveBeenCalledOnce();
		expect(resetFlow).toHaveBeenCalledOnce();
	});
});

describe("useAgentWorkflowBarViewModel stored session refresh (C10)", () => {
	const persistenceDeps: NavigationSessionPersistenceContextType = {
		useCogniteSdk: (): CogniteClient =>
			createMockCogniteClient({ project: "qa-proj" }),
		buildNavigationSessionStorageKey,
		clearNavigationSnapshot,
		createNavigationSnapshot,
		loadNavigationSnapshot,
		saveNavigationSnapshot,
	};

	let navWrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		const queryClient = createTestQueryClient();
		navWrapper = ({ children }) => (
			<QueryClientProvider client={queryClient}>
				<NavigationSessionPersistenceContext.Provider value={persistenceDeps}>
					<NavigationProvider>{children}</NavigationProvider>
				</NavigationSessionPersistenceContext.Provider>
			</QueryClientProvider>
		);
		resetInvestigationDbForTests();
		resetCauseMap();
		sessionStorage.clear();
	});

	afterEach(() => {
		resetInvestigationDbForTests();
		sessionStorage.clear();
	});

	it("marks steps 3 and 4 non-navigable after clearEvidenceAndRcaLayers", async () => {
		const asset = { space: "sp", externalId: "pump-c10", name: "Pump" };
		const c10Key = defined(
			buildInvestigationSessionKey({
				assetSpace: "sp",
				assetExternalId: "pump-c10",
				problemDescription: "Leak",
			})
		);
		const input = {
			identity: {
				assetSpace: "sp",
				assetExternalId: "pump-c10",
				problemDescription: "Leak",
			},
			assetName: "Pump",
		};
		await upsertEvidenceLayer(input, {
			data: createEmptyParsedEvidence(),
			removed: EMPTY_REMOVED_EVIDENCE,
		});
		await upsertRcaLayer(input, { text: "RCA text", causeMapLevels: [] });

		const { result } = renderHook(
			() => ({ nav: useNavigation(), bar: useAgentWorkflowBarViewModel(4) }),
			{ wrapper: navWrapper }
		);
		act(() =>
			result.current.nav.startInvestigationFlow({
				startingPoint: { asset, problemDescription: "Leak" },
			})
		);
		await waitFor(() =>
			expect(result.current.nav.activeSessionKey).toBe(c10Key)
		);
		await waitFor(async () =>
			expect((await getSession(c10Key))?.rca).toBeDefined()
		);
		await waitFor(() =>
			expect(result.current.bar.isStepNavigable(3)).toBe(true)
		);

		await act(async () => {
			await result.current.nav.clearEvidenceAndRcaLayers();
		});
		await new Promise((resolve) => setTimeout(resolve, 300));

		expect({
			memEvidence: result.current.nav.investigationEvidenceCache[c10Key],
			step3: result.current.bar.isStepNavigable(2),
			step4: result.current.bar.isStepNavigable(3),
		}).toEqual({ memEvidence: undefined, step3: false, step4: false });
	});
});

function createStoredSessionWithEvidenceAndRca(): InvestigationSessionRecord {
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
		rca: {
			text: "# RCA draft",
			causeMapLevels: [],
			completedAt: "2026-07-01T13:00:00.000Z",
		},
	};
}
