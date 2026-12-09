import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import {
	type ComponentType,
	type ReactNode,
	StrictMode,
	useState,
} from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	CuratedSessionEvidenceContext,
	useCuratedSessionEvidence,
} from "@/hooks/useCuratedSessionEvidence";
import {
	DataRetrievalViewModelContext,
	type DataRetrievalViewModelContextType,
	useDataRetrievalViewModel,
} from "@/hooks/useDataRetrievalViewModel";
import {
	EvidenceRetrievalContext,
	type EvidenceRetrievalContextType,
	useEvidenceRetrieval,
} from "@/hooks/useEvidenceRetrieval";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import { defined } from "@/test/defined";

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
	let mockUseNavigation: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["useNavigation"]>
	>;
	let mockUseEvidencePreview: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["useEvidencePreview"]>
	>;
	let mockUseCogniteSdk: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["useCogniteSdk"]>
	>;
	let mockUseAgentAvailability: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["useAgentAvailability"]>
	>;
	let mockUseInvestigationSessionKey: ReturnType<
		typeof vi.fn<
			DataRetrievalViewModelContextType["useInvestigationSessionKey"]
		>
	>;
	let mockUseEvidenceRetrieval: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>
	>;
	let mockEnrichEvidence: ReturnType<
		typeof vi.fn<DataRetrievalViewModelContextType["enrichEvidence"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockUseNavigation = vi.fn(() => createMockNavigation());
		mockUseEvidencePreview = vi.fn(() => ({
			preview: null,
			openPreview: vi.fn(),
			closePreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: vi.fn(() => false),
		}));
		mockUseCogniteSdk = vi.fn(() => createMockCogniteClient());
		mockUseAgentAvailability = vi.fn(
			() =>
				({
					data: { ok: true, issues: [] },
					dataUpdatedAt: 0,
					error: null,
					errorUpdatedAt: 0,
					failureCount: 0,
					failureReason: null,
					errorUpdateCount: 0,
					isError: false,
					isFetched: true,
					isFetchedAfterMount: true,
					isFetching: false,
					isInitialLoading: false,
					isLoading: false,
					isLoadingError: false,
					isPaused: false,
					isPending: false,
					isPlaceholderData: false,
					isRefetchError: false,
					isRefetching: false,
					isStale: false,
					isSuccess: true,
					isEnabled: true,
					status: "success",
					fetchStatus: "idle",
					promise: Promise.resolve({ ok: true, issues: [] }),
					refetch: vi.fn(),
				}) as ReturnType<
					DataRetrievalViewModelContextType["useAgentAvailability"]
				>
		);
		mockUseInvestigationSessionKey = vi.fn(() => null);
		mockUseEvidenceRetrieval = vi.fn(
			() =>
				({
					data: undefined,
					conversation: null,
					isLoading: false,
					error: null,
					refetch: vi.fn(),
					isFetching: false,
				}) as ReturnType<
					DataRetrievalViewModelContextType["useEvidenceRetrieval"]
				>
		);
		mockEnrichEvidence = vi.fn(async (_sdk, item: ParsedEvidence) => item);

		const mockContext: DataRetrievalViewModelContextType = {
			useNavigation: mockUseNavigation,
			useEvidencePreview: mockUseEvidencePreview,
			useCogniteSdk: mockUseCogniteSdk,
			useAgentAvailability: mockUseAgentAvailability,
			useInvestigationSessionKey: mockUseInvestigationSessionKey,
			useCuratedSessionEvidence,
			useEvidenceRetrieval: mockUseEvidenceRetrieval,
			enrichEvidence: mockEnrichEvidence,
		};
		wrapper = ({ children }) => (
			<CuratedSessionEvidenceContext.Provider
				value={{
					useNavigation: mockUseNavigation,
					useInvestigationSessionKey: mockUseInvestigationSessionKey,
				}}
			>
				<DataRetrievalViewModelContext.Provider value={mockContext}>
					{children}
				</DataRetrievalViewModelContext.Provider>
			</CuratedSessionEvidenceContext.Provider>
		);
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

		const { result } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper,
		});

		expect(mockUseNavigation).toHaveBeenCalled();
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
		} as ReturnType<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>);

		const { result } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper,
		});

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
		} as ReturnType<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>);

		const { result } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper,
		});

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
		} as ReturnType<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>);

		const { result } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper,
		});

		await waitFor(() => {
			expect(mockEnrichEvidence).toHaveBeenCalled();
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

	it("calls the retrieval agent once on fresh entry (run-fresh) under StrictMode", async () => {
		const callAgent = vi.fn().mockResolvedValue({
			evidence,
			conversation: [],
		});
		const clearEvidenceAndRcaLayers = vi.fn(
			() =>
				new Promise<void>((resolve) => {
					setTimeout(resolve, 16);
				})
		);
		const sdk = createMockCogniteClient();
		const queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});

		const retrievalDeps: EvidenceRetrievalContextType = {
			useCogniteSdk: () => sdk,
			callEvidenceRetrievalAgent:
				callAgent as EvidenceRetrievalContextType["callEvidenceRetrievalAgent"],
		};

		function Harness() {
			const [entryMode, setEntryMode] = useState<
				"run-fresh" | "use-cached" | null
			>("run-fresh");
			const navValue = createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {},
				evidenceEntryMode: entryMode,
				clearEvidenceEntryMode: () => setEntryMode(null),
				clearEvidenceAndRcaLayers,
				loadEvidenceFromStore: vi.fn(async () => false),
			});
			const vmDeps: DataRetrievalViewModelContextType = {
				useNavigation: () => navValue,
				useEvidencePreview: mockUseEvidencePreview,
				useCogniteSdk: () => sdk,
				useAgentAvailability: mockUseAgentAvailability,
				useInvestigationSessionKey: () => sessionKey,
				useCuratedSessionEvidence,
				useEvidenceRetrieval,
				enrichEvidence: mockEnrichEvidence,
			};

			return (
				<CuratedSessionEvidenceContext.Provider
					value={{
						useNavigation: () => navValue,
						useInvestigationSessionKey: () => sessionKey,
					}}
				>
					<DataRetrievalViewModelContext.Provider value={vmDeps}>
						<StrictModeConsumer />
					</DataRetrievalViewModelContext.Provider>
				</CuratedSessionEvidenceContext.Provider>
			);
		}

		let latestResult: ReturnType<typeof useDataRetrievalViewModel> | undefined;
		function StrictModeConsumer() {
			latestResult = useDataRetrievalViewModel();
			return null;
		}

		const strictWrapper = ({ children }: { children: ReactNode }) => (
			<StrictMode>
				<QueryClientProvider client={queryClient}>
					<EvidenceRetrievalContext.Provider value={retrievalDeps}>
						<Harness />
						{children}
					</EvidenceRetrievalContext.Provider>
				</QueryClientProvider>
			</StrictMode>
		);

		renderHook(() => null, { wrapper: strictWrapper });

		await waitFor(() => {
			expect(latestResult?.displayEvidence).toBeDefined();
		});
		await new Promise((resolve) => setTimeout(resolve, 50));

		expect(callAgent).toHaveBeenCalledTimes(1);
	});

	it("calls the retrieval agent once on cache-miss silent hydrate and surfaces one-shot failure under StrictMode", async () => {
		const callAgent = vi
			.fn()
			.mockRejectedValueOnce(new Error("Unparseable agent reply"))
			.mockResolvedValue({
				evidence,
				conversation: [],
			});
		const loadEvidenceFromStore = vi.fn(
			() =>
				new Promise<boolean>((resolve) => {
					setTimeout(() => resolve(false), 16);
				})
		);
		const sdk = createMockCogniteClient();
		const queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});

		const retrievalDeps: EvidenceRetrievalContextType = {
			useCogniteSdk: () => sdk,
			callEvidenceRetrievalAgent:
				callAgent as EvidenceRetrievalContextType["callEvidenceRetrievalAgent"],
		};

		const navValue = createMockNavigation({
			activeFlow: "investigation",
			selectedAsset,
			problemDescription,
			activeSessionKey: sessionKey,
			investigationEvidenceCache: {},
			evidenceEntryMode: null,
			loadEvidenceFromStore,
		});
		const vmDeps: DataRetrievalViewModelContextType = {
			useNavigation: () => navValue,
			useEvidencePreview: mockUseEvidencePreview,
			useCogniteSdk: () => sdk,
			useAgentAvailability: mockUseAgentAvailability,
			useInvestigationSessionKey: () => sessionKey,
			useCuratedSessionEvidence,
			useEvidenceRetrieval,
			enrichEvidence: mockEnrichEvidence,
		};

		const strictWrapper = ({ children }: { children: ReactNode }) => (
			<StrictMode>
				<QueryClientProvider client={queryClient}>
					<EvidenceRetrievalContext.Provider value={retrievalDeps}>
						<CuratedSessionEvidenceContext.Provider
							value={{
								useNavigation: () => navValue,
								useInvestigationSessionKey: () => sessionKey,
							}}
						>
							<DataRetrievalViewModelContext.Provider value={vmDeps}>
								{children}
							</DataRetrievalViewModelContext.Provider>
						</CuratedSessionEvidenceContext.Provider>
					</EvidenceRetrievalContext.Provider>
				</QueryClientProvider>
			</StrictMode>
		);

		const { result } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper: strictWrapper,
		});

		await waitFor(() => {
			expect(result.current.error?.message).toBe("Unparseable agent reply");
		});
		await new Promise((resolve) => setTimeout(resolve, 50));

		expect(callAgent).toHaveBeenCalledTimes(1);
	});

	it("logs enrichment failure without unhandled rejection and keeps un-enriched evidence", async () => {
		const consoleErrorSpy = vi
			.spyOn(console, "error")
			.mockImplementation(() => {});
		const setInvestigationEvidence = vi.fn();
		const enrichmentError = new Error("Enrichment failed");
		mockEnrichEvidence.mockRejectedValue(enrichmentError);
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {},
				setInvestigationEvidence,
				loadEvidenceFromStore: vi.fn(async () => false),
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
		} as ReturnType<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>);

		try {
			const { result } = renderHook(() => useDataRetrievalViewModel(), {
				wrapper,
			});

			await waitFor(() => {
				expect(consoleErrorSpy).toHaveBeenCalled();
			});

			expect(setInvestigationEvidence).not.toHaveBeenCalled();
			expect(result.current.displayEvidence).toEqual(evidence);
		} finally {
			consoleErrorSpy.mockRestore();
		}
	});

	it("does not write enrichment result for a stale sessionKey after session changes", async () => {
		let resolveFirstEnrichment: ((value: ParsedEvidence) => void) | undefined;
		const enrichedForOldSession: ParsedEvidence = {
			...evidence,
			files: [
				{
					space: "cdf_cdm",
					externalId: "file-1",
					name: "Enriched Manual",
				},
			],
		};
		mockEnrichEvidence
			.mockImplementationOnce(
				() =>
					new Promise<ParsedEvidence>((resolve) => {
						resolveFirstEnrichment = resolve;
					})
			)
			.mockImplementation(async (_sdk, item: ParsedEvidence) => item);

		let currentSessionKey: string | null = sessionKey;
		const setInvestigationEvidence = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				investigationEvidenceCache: {},
				setInvestigationEvidence,
				loadEvidenceFromStore: vi.fn(async () => false),
			})
		);
		mockUseInvestigationSessionKey.mockImplementation(() => currentSessionKey);
		mockUseEvidenceRetrieval.mockReturnValue({
			data: { evidence, conversation: [] },
			conversation: [],
			isLoading: false,
			error: null,
			refetch: vi.fn(),
			isFetching: false,
		} as ReturnType<DataRetrievalViewModelContextType["useEvidenceRetrieval"]>);

		const { rerender } = renderHook(() => useDataRetrievalViewModel(), {
			wrapper,
		});

		await waitFor(() => {
			expect(mockEnrichEvidence).toHaveBeenCalledTimes(1);
		});

		currentSessionKey = "other-session-key";
		rerender();

		await act(async () => {
			resolveFirstEnrichment?.(enrichedForOldSession);
			await Promise.resolve();
		});

		expect(setInvestigationEvidence).not.toHaveBeenCalledWith(
			sessionKey,
			enrichedForOldSession
		);
	});
});
