import { useCogniteSdk } from "@cognite/app-sdk/react";
import { act, renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useAgentAvailability } from "@/hooks/useAgentAvailability";
import { useDataRetrievalViewModel } from "@/hooks/useDataRetrievalViewModel";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useEvidenceRetrieval } from "@/hooks/useEvidenceRetrieval";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { enrichEvidence } from "@/services/enrichEvidence";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import { defined } from "@/test/defined";

// Isolates ViewModel unit test from real evidence retrieval agent calls
vi.mock("@/hooks/useEvidenceRetrieval");
// Isolates ViewModel unit test from real agent availability network checks
vi.mock("@/hooks/useAgentAvailability");
// Provides controllable navigation state for ViewModel unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for ViewModel unit test
vi.mock("@/hooks/useInvestigationSessionKey");
// Provides controllable evidence preview state for ViewModel unit test
vi.mock("@/hooks/useEvidencePreview");
// Isolates ViewModel unit test from real CDF evidence enrichment calls
vi.mock("@/services/enrichEvidence", () => ({
	enrichEvidence: vi.fn(async (_sdk, evidence: ParsedEvidence) => evidence),
}));

const mockUseEvidenceRetrieval = vi.mocked(useEvidenceRetrieval);
const mockUseAgentAvailability = vi.mocked(useAgentAvailability);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);
const mockUseEvidencePreview = vi.mocked(useEvidencePreview);
const mockUseCogniteSdk = vi.mocked(useCogniteSdk);
const mockEnrichEvidence = vi.mocked(enrichEvidence);

const selectedAsset = {
	space: "cdf_cdm",
	externalId: "pump-001",
	name: "Pump 001",
	sourceId: "SRC-1",
};
const problemDescription = "Leak detected";
const sessionKey = defined(
	buildInvestigationSessionKey({
		assetSpace: selectedAsset.space,
		assetExternalId: selectedAsset.externalId,
		problemDescription,
	})
);

const evidence: ParsedEvidence = {
	files: [{ space: "cdf_cdm", externalId: "file-1", name: "Manual" }],
	timeSeries: [{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" }],
	workOrders: [],
	notifications: [],
	assets: [],
};

describe(useDataRetrievalViewModel.name, () => {
	beforeEach(() => {
		mockEnrichEvidence.mockClear();
		mockUseCogniteSdk.mockReturnValue(createMockCogniteClient());
		mockUseEvidencePreview.mockReturnValue({
			preview: null,
			openPreview: vi.fn(),
			closePreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(() => false),
		});
		mockUseAgentAvailability.mockReturnValue({
			data: { ok: true, issues: [] },
			isError: false,
			error: null,
			isFetching: false,
			refetch: vi.fn(),
		} as never);
	});

	it("reports inactive investigation and navigates back to incident", () => {
		const navigate = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: null,
				selectedAsset: null,
				navigate,
			})
		);
		mockUseInvestigationSessionKey.mockReturnValue(null);
		mockUseEvidenceRetrieval.mockReturnValue({
			data: undefined,
			conversation: null,
			isLoading: false,
			error: null,
			refetch: vi.fn(),
			isFetching: false,
		} as never);

		const { result } = renderHook(() => useDataRetrievalViewModel());

		expect(result.current.hasActiveInvestigation).toBe(false);
		act(() => {
			result.current.navigateToIncident();
		});
		expect(navigate).toHaveBeenCalledWith("incident");
	});

	it("exposes loading state while agent retrieval is running", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {},
				loadEvidenceFromStore: vi.fn(async () => false),
			})
		);
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseEvidenceRetrieval.mockReturnValue({
			data: undefined,
			conversation: null,
			isLoading: true,
			error: null,
			refetch: vi.fn(),
			isFetching: false,
		} as never);

		const { result } = renderHook(() => useDataRetrievalViewModel());

		await waitFor(() => {
			expect(result.current.isLoadingEvidence).toBe(true);
			expect(result.current.loadingMessage).toBe(
				"Running data retrieval agent…"
			);
		});
	});

	it("exposes error state and invokes refetch on retry", async () => {
		const refetch = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {},
				loadEvidenceFromStore: vi.fn(async () => false),
			})
		);
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseEvidenceRetrieval.mockReturnValue({
			data: undefined,
			conversation: null,
			isLoading: false,
			error: new Error("Agent unavailable"),
			refetch,
			isFetching: false,
		} as never);

		const { result } = renderHook(() => useDataRetrievalViewModel());

		await waitFor(() => {
			expect(result.current.error?.message).toBe("Agent unavailable");
		});

		act(() => {
			result.current.onRetryRetrieval();
		});
		expect(refetch).toHaveBeenCalledTimes(1);
	});

	it("enriches retrieved evidence and scopes showRemoved state per tab", async () => {
		const setInvestigationEvidence = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: { [sessionKey]: evidence },
				setInvestigationEvidence,
			})
		);
		mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
		mockUseEvidenceRetrieval.mockReturnValue({
			data: { evidence, conversation: [] },
			conversation: [],
			isLoading: false,
			error: null,
			refetch: vi.fn(),
			isFetching: false,
		} as never);

		const { result } = renderHook(() => useDataRetrievalViewModel());

		await waitFor(() => {
			expect(setInvestigationEvidence).toHaveBeenCalledWith(
				sessionKey,
				evidence
			);
		});

		expect(result.current.showRcaAction).toBe(true);
		expect(result.current.activeTab).toBe("files");
		expect(result.current.showRemoved).toBe(false);

		act(() => {
			result.current.onShowRemovedChange(true);
		});
		expect(result.current.showRemoved).toBe(true);

		act(() => {
			result.current.onActiveTabChange("timeSeries");
		});
		expect(result.current.activeTab).toBe("timeSeries");
		expect(result.current.showRemoved).toBe(false);
	});
});
