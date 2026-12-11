import "fake-indexeddb/auto";

import type { CogniteClient } from "@cognite/sdk";
import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";
import {
	RCAAgentContext,
	type RCAAgentContextType,
	useRCAAgent,
} from "@/hooks/useRCAAgent";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	getSession,
	resetInvestigationDbForTests,
} from "@/services/investigationSessionStore";
import {
	commitCauseMapSnapshot,
	pushCauseMapLevel,
	resetCauseMap,
} from "@/stores/causeMapStore";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { defined } from "@/test/defined";

const asset = { space: "cdf_cdm", externalId: "pump-1", name: "Pump 1" };
const evidence = {
	files: [{ space: "cdf_cdm", externalId: "f1" }],
	timeSeries: [{ space: "cdf_cdm", externalId: "ts1" }],
	assets: [],
	workOrders: [],
	notifications: [],
};

function createWrapper(
	deps: RCAAgentContextType
): ComponentType<{ children: ReactNode }> {
	const queryClient = createTestQueryClient();
	return ({ children }) => (
		<QueryClientProvider client={queryClient}>
			<NavigationProvider>
				<RCAAgentContext.Provider value={deps}>
					{children}
				</RCAAgentContext.Provider>
			</NavigationProvider>
		</QueryClientProvider>
	);
}

describe("useRCAAgent", () => {
	let mockCallRca: ReturnType<typeof vi.fn>;
	let deps: RCAAgentContextType;

	beforeEach(() => {
		resetCauseMap();
		resetInvestigationDbForTests();
		const stableSdk = { project: "test-project" } as CogniteClient;
		mockCallRca = vi.fn().mockResolvedValue({ text: "", conversation: [] });
		deps = {
			useCogniteSdk: () => stableSdk,
			useNavigation,
			callRcaAnalysisAgent:
				mockCallRca as RCAAgentContextType["callRcaAnalysisAgent"],
			commitCauseMapSnapshot,
			resetCauseMap,
		};
		sessionStorage.clear();
	});

	it("calls the RCA agent and stores the draft text", async () => {
		mockCallRca.mockResolvedValue({
			text: "# RCA Report\n\nRoot cause identified.",
			conversation: [
				{
					role: "user",
					content: { type: "text", text: "Analyze pump failure" },
				},
			],
		});

		const { result } = renderHook(
			() => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, evidence, "High vibration"),
			}),
			{ wrapper: createWrapper(deps) }
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
		});

		await waitFor(() => {
			expect(result.current.agent.rcaText).toContain("Root cause identified");
		});

		expect(result.current.agent.conversation).toHaveLength(1);

		expect(mockCallRca).toHaveBeenCalledWith(
			expect.objectContaining({ project: "test-project" }),
			expect.objectContaining({
				assetExternalId: "pump-1",
				problemDescription: "High vibration",
				evidence,
			}),
			expect.any(Function),
			expect.any(AbortSignal)
		);
		expect(result.current.agent.isLoading).toBe(false);
		expect(result.current.agent.error).toBeNull();

		const activeSessionKey = defined(
			result.current.navigation.activeSessionKey
		);
		expect(activeSessionKey).toBeTruthy();
		expect(result.current.navigation.rcaCache[activeSessionKey]).toContain(
			"Root cause identified"
		);
	});

	it("persists cause map levels to IndexedDB after agent success", async () => {
		mockCallRca.mockImplementation(async () => {
			pushCauseMapLevel({
				name: "Equipment Class",
				selectedKey: "pump",
				evaluations: [
					{
						key: "pump",
						label: "Centrifugal pump",
						relevant: true,
						reason: "Asset type",
					},
				],
			});
			return {
				text: "# RCA Report\n\nRoot cause identified.",
				conversation: [],
			};
		});

		const { result } = renderHook(
			() => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, evidence, "High vibration"),
			}),
			{ wrapper: createWrapper(deps) }
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
		});

		await waitFor(() => {
			expect(result.current.agent.rcaText).toContain("Root cause identified");
		});

		const activeSessionKey = result.current.navigation.activeSessionKey;
		expect(activeSessionKey).toBeTruthy();

		await waitFor(async () => {
			const session = await getSession(defined(activeSessionKey));
			expect(session?.rca?.causeMapLevels).toHaveLength(1);
			expect(session?.rca?.causeMapLevels[0]?.evaluations[0]?.label).toBe(
				"Centrifugal pump"
			);
		});
	});

	it("does not call the agent when evidence is missing", async () => {
		const { result } = renderHook(
			() => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, undefined, "High vibration"),
			}),
			{ wrapper: createWrapper(deps) }
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
		});

		expect(mockCallRca).not.toHaveBeenCalled();
	});

	it("uses cached RCA without calling the agent on first load", async () => {
		const sessionKey = defined(
			buildInvestigationSessionKey({
				assetSpace: asset.space,
				assetExternalId: asset.externalId,
				problemDescription: "High vibration",
			})
		);

		const { result, rerender } = renderHook(
			(props: { evidence: ParsedEvidence | undefined }) => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, props.evidence, "High vibration"),
			}),
			{
				wrapper: createWrapper(deps),
				initialProps: { evidence: undefined as ParsedEvidence | undefined },
			}
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
			result.current.navigation.cacheRCA(sessionKey, "# Cached RCA");
		});

		rerender({ evidence: evidence as ParsedEvidence });

		await waitFor(() => {
			expect(result.current.agent.rcaText).toBe("# Cached RCA");
		});
		expect(result.current.agent.isLoading).toBe(false);
		expect(mockCallRca).not.toHaveBeenCalled();
	});

	it("defers the agent while entry mode is being applied", async () => {
		const sessionKey = defined(
			buildInvestigationSessionKey({
				assetSpace: asset.space,
				assetExternalId: asset.externalId,
				problemDescription: "High vibration",
			})
		);

		const { result, rerender } = renderHook(
			(props: { evidence: ParsedEvidence | undefined }) => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, props.evidence, "High vibration", true),
			}),
			{
				wrapper: createWrapper(deps),
				initialProps: { evidence: undefined as ParsedEvidence | undefined },
			}
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
			result.current.navigation.cacheRCA(sessionKey, "# Deferred RCA");
		});

		rerender({ evidence: evidence as ParsedEvidence });

		expect(result.current.agent.rcaText).toBe("# Deferred RCA");
		expect(result.current.agent.isLoading).toBe(false);
		expect(mockCallRca).not.toHaveBeenCalled();
	});

	it("does not re-run the agent after retry when only the evidence object identity changes", async () => {
		const mkEvidence = (): ParsedEvidence => ({
			files: [{ space: "cdf_cdm", externalId: "f1" }],
			timeSeries: [],
			assets: [],
			workOrders: [],
			notifications: [],
		});
		const stableSdk = { project: "test-project" } as CogniteClient;
		const stableDeps: RCAAgentContextType = {
			...deps,
			useCogniteSdk: () => stableSdk,
		};
		mockCallRca.mockResolvedValue({ text: "# RCA", conversation: [] });

		const { result, rerender } = renderHook(
			(props: { evidence: ParsedEvidence | undefined }) => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, props.evidence, "Leak"),
			}),
			{
				wrapper: createWrapper(stableDeps),
				initialProps: { evidence: undefined as ParsedEvidence | undefined },
			}
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: { asset, problemDescription: "Leak" },
			});
		});

		rerender({ evidence: mkEvidence() });
		await waitFor(() => expect(mockCallRca).toHaveBeenCalledTimes(1));
		await waitFor(() => expect(result.current.agent.isLoading).toBe(false));

		act(() => result.current.agent.retry());
		await waitFor(() => expect(mockCallRca).toHaveBeenCalledTimes(2));
		await waitFor(() => expect(result.current.agent.isLoading).toBe(false));
		await new Promise((r) => setTimeout(r, 200));
		const afterRetry = mockCallRca.mock.calls.length;

		rerender({ evidence: mkEvidence() });
		await new Promise((r) => setTimeout(r, 300));

		expect(mockCallRca).toHaveBeenCalledTimes(afterRetry);
	});

	it("aborts the in-flight agent request on unmount", async () => {
		let capturedSignal: AbortSignal | undefined;
		mockCallRca.mockImplementation(
			(_sdk, _input, _onProgress, signal?: AbortSignal) => {
				capturedSignal = signal;
				return new Promise(() => {});
			}
		);

		const { result, rerender, unmount } = renderHook(
			(props: { evidence: ParsedEvidence | undefined }) => ({
				navigation: useNavigation(),
				agent: useRCAAgent(asset, props.evidence, "High vibration"),
			}),
			{
				wrapper: createWrapper(deps),
				initialProps: { evidence: undefined as ParsedEvidence | undefined },
			}
		);

		await act(async () => {
			result.current.navigation.startInvestigationFlow({
				startingPoint: {
					asset,
					problemDescription: "High vibration",
				},
			});
		});

		rerender({ evidence });

		await waitFor(() => expect(mockCallRca).toHaveBeenCalledTimes(1));
		expect(capturedSignal?.aborted).toBe(false);

		unmount();

		expect(capturedSignal?.aborted).toBe(true);
	});
});
