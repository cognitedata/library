import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	CuratedSessionEvidenceContext,
	useCuratedSessionEvidence,
} from "@/hooks/useCuratedSessionEvidence";
import {
	RCAAnalysisViewModelContext,
	type RCAAnalysisViewModelContextType,
	useRCAAnalysisViewModel,
} from "@/hooks/useRCAAnalysisViewModel";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	getCauseMapInspectionSnapshot,
	resetCauseMap,
} from "@/stores/causeMapStore";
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

describe(useRCAAnalysisViewModel.name, () => {
	let mockUseNavigation: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["useNavigation"]>
	>;
	let mockUseInvestigationSessionKey: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["useInvestigationSessionKey"]>
	>;
	let mockUseRCAAgent: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["useRCAAgent"]>
	>;
	let mockUseAskAtlasPaia: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["useAskAtlasPaia"]>
	>;
	let mockUseCauseMapStore: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["useCauseMapStore"]>
	>;
	let mockSetRcaPaiaResourceContext: ReturnType<
		typeof vi.fn<RCAAnalysisViewModelContextType["setRcaPaiaResourceContext"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		resetCauseMap();
		mockUseNavigation = vi.fn(() => createMockNavigation());
		mockUseInvestigationSessionKey = vi.fn(() => sessionKey);
		mockUseRCAAgent = vi.fn(() => ({
			rcaText: null,
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: null,
			retry: vi.fn(),
			rcaAgentRunning: false,
		}));
		mockUseAskAtlasPaia = vi.fn(() => ({
			canAskAtlas: true,
			isOpening: false,
			error: null,
			openAskAtlas: vi.fn(async () => undefined),
			clearError: vi.fn(),
		}));
		mockUseCauseMapStore = vi.fn(() => ({
			levels: [],
			isEditing: false,
			history: [],
			historyIndex: -1,
			snapshotVersion: 0,
		}));
		mockSetRcaPaiaResourceContext = vi.fn();

		const mockContext: RCAAnalysisViewModelContextType = {
			useNavigation: mockUseNavigation,
			useInvestigationSessionKey: mockUseInvestigationSessionKey,
			useCuratedSessionEvidence,
			useRCAAgent: mockUseRCAAgent,
			useAskAtlasPaia: mockUseAskAtlasPaia,
			useCauseMapStore: mockUseCauseMapStore,
			getCauseMapInspectionSnapshot,
			setRcaPaiaResourceContext: mockSetRcaPaiaResourceContext,
		};
		wrapper = ({ children }) => (
			<CuratedSessionEvidenceContext.Provider
				value={{
					useNavigation: mockUseNavigation,
					useInvestigationSessionKey: mockUseInvestigationSessionKey,
				}}
			>
				<RCAAnalysisViewModelContext.Provider value={mockContext}>
					{children}
				</RCAAnalysisViewModelContext.Provider>
			</CuratedSessionEvidenceContext.Provider>
		);
	});

	it("hydrates saved evidence from store when cache is empty", async () => {
		let resolveLoad: ((value: boolean) => void) | undefined;
		const loadEvidenceFromStore = vi.fn(
			() =>
				new Promise<boolean>((resolve) => {
					resolveLoad = resolve;
				})
		);

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				loadEvidenceFromStore,
			})
		);

		const { result } = renderHook(() => useRCAAnalysisViewModel(), { wrapper });

		expect(mockUseNavigation).toHaveBeenCalled();
		expect(result.current.isHydratingEvidence).toBe(true);

		await act(async () => {
			resolveLoad?.(false);
		});

		await waitFor(() => {
			expect(result.current.isHydratingEvidence).toBe(false);
		});
		expect(loadEvidenceFromStore).toHaveBeenCalledTimes(1);
	});

	it("caches RCA draft, exports report, and opens Ask Atlas on success", async () => {
		const navigate = vi.fn();
		const cacheRCA = vi.fn();
		const openAskAtlas = vi.fn(async () => undefined);
		const clearAskAtlasError = vi.fn();

		mockUseAskAtlasPaia.mockReturnValue({
			canAskAtlas: true,
			isOpening: false,
			error: null,
			openAskAtlas,
			clearError: clearAskAtlasError,
		});
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {
					[sessionKey]: createEmptyParsedEvidence(),
				},
				navigate,
				cacheRCA,
				loadRcaFromStore: vi.fn(async () => false),
			})
		);
		mockUseRCAAgent.mockReturnValue({
			rcaText: "# Executive Summary",
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: null,
			retry: vi.fn(),
			rcaAgentRunning: false,
		});

		const { result } = renderHook(() => useRCAAnalysisViewModel(), { wrapper });

		expect(result.current.hasActiveInvestigation).toBe(true);
		expect(result.current.rcaText).toBe("# Executive Summary");
		expect(result.current.askAtlasReady).toBe(true);
		expect(cacheRCA).toHaveBeenCalledWith(sessionKey, "# Executive Summary");
		expect(mockSetRcaPaiaResourceContext).toHaveBeenCalledWith({
			sessionKey,
			rcaText: "# Executive Summary",
		});

		act(() => {
			result.current.handleExportReport();
		});
		expect(navigate).toHaveBeenCalledWith("report-generation");

		await act(async () => {
			await result.current.handleAskAtlas();
		});
		expect(clearAskAtlasError).toHaveBeenCalledTimes(1);
		expect(openAskAtlas).toHaveBeenCalledWith({
			sessionKey,
			rcaText: "# Executive Summary",
		});
	});

	it("clears stored RCA layer before retrying on error", async () => {
		const retry = vi.fn();
		const clearRcaLayerFromStore = vi.fn(async () => undefined);

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {
					[sessionKey]: createEmptyParsedEvidence(),
				},
				clearRcaLayerFromStore,
				loadRcaFromStore: vi.fn(async () => false),
			})
		);
		mockUseRCAAgent.mockReturnValue({
			rcaText: null,
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: new Error("Agent unavailable"),
			retry,
			rcaAgentRunning: false,
		});

		const { result } = renderHook(() => useRCAAnalysisViewModel(), { wrapper });

		expect(result.current.error?.message).toBe("Agent unavailable");

		await act(async () => {
			result.current.handleRcaRetry();
		});

		await waitFor(() => {
			expect(clearRcaLayerFromStore).toHaveBeenCalledTimes(1);
			expect(retry).toHaveBeenCalledTimes(1);
		});
	});
});
