import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	AgentWorkflowBarViewModelContext,
	type AgentWorkflowBarViewModelContextType,
	useAgentWorkflowBarViewModel,
} from "@/hooks/useAgentWorkflowBarViewModel";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
} from "@/services/investigationSessionStore";
import { createMockNavigation } from "@/test/createMockNavigation";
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
		wrapper = ({ children }) => (
			<AgentWorkflowBarViewModelContext.Provider value={mockContext}>
				{children}
			</AgentWorkflowBarViewModelContext.Provider>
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
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				resetFlow,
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
		expect(resetFlow).toHaveBeenCalledOnce();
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
