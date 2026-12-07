import { act, renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useAskAtlasPaia } from "@/hooks/useAskAtlasPaia";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { useRCAAgent } from "@/hooks/useRCAAgent";
import { useRCAAnalysisViewModel } from "@/hooks/useRCAAnalysisViewModel";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import { resetCauseMap } from "@/stores/causeMapStore";
import { createMockNavigation } from "@/test/createMockNavigation";
import { defined } from "@/test/defined";

// Isolates ViewModel unit test from real RCA agent network calls
vi.mock("@/hooks/useRCAAgent");
// Isolates ViewModel unit test from real Atlas/PAIA network calls
vi.mock("@/hooks/useAskAtlasPaia");
// Provides controllable navigation state for ViewModel unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for ViewModel unit test
vi.mock("@/hooks/useInvestigationSessionKey");

const mockUseRCAAgent = vi.mocked(useRCAAgent);
const mockUseAskAtlasPaia = vi.mocked(useAskAtlasPaia);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);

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
	beforeEach(() => {
		resetCauseMap();
		mockUseAskAtlasPaia.mockReturnValue({
			canAskAtlas: true,
			isOpening: false,
			error: null,
			openAskAtlas: vi.fn(async () => undefined),
			clearError: vi.fn(),
		});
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
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseRCAAgent.mockReturnValue({
			rcaText: null,
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: null,
			retry: vi.fn(),
			rcaAgentRunning: false,
		});

		const { result } = renderHook(() => useRCAAnalysisViewModel());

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
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseRCAAgent.mockReturnValue({
			rcaText: "# Executive Summary",
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: null,
			retry: vi.fn(),
			rcaAgentRunning: false,
		});

		const { result } = renderHook(() => useRCAAnalysisViewModel());

		expect(result.current.hasActiveInvestigation).toBe(true);
		expect(result.current.rcaText).toBe("# Executive Summary");
		expect(result.current.askAtlasReady).toBe(true);
		expect(cacheRCA).toHaveBeenCalledWith(sessionKey, "# Executive Summary");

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
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseRCAAgent.mockReturnValue({
			rcaText: null,
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: new Error("Agent unavailable"),
			retry,
			rcaAgentRunning: false,
		});

		const { result } = renderHook(() => useRCAAnalysisViewModel());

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
