import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import {
	EvidenceRetrievalContext,
	type EvidenceRetrievalContextType,
	useEvidenceRetrieval,
} from "@/hooks/useEvidenceRetrieval";

const context = {
	assetSpace: "cdf_cdm",
	assetExternalId: "pump-001",
	problemDescription: "High vibration",
};

const evidence = {
	files: [],
	timeSeries: [{ space: "cdf_cdm", externalId: "ts-1" }],
	workOrders: [],
	notifications: [],
	assets: [],
};

const conversation = [
	{
		role: "user" as const,
		content: { type: "text" as const, text: "Retrieve evidence" },
	},
	{
		role: "agent" as const,
		content: { type: "text" as const, text: '{"time_series":[]}' },
	},
];

function createWrapper(
	deps: EvidenceRetrievalContextType,
	queryClient?: QueryClient
): ComponentType<{ children: ReactNode }> {
	const client =
		queryClient ??
		new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
	return ({ children }) => (
		<QueryClientProvider client={client}>
			<EvidenceRetrievalContext.Provider value={deps}>
				{children}
			</EvidenceRetrievalContext.Provider>
		</QueryClientProvider>
	);
}

describe(useEvidenceRetrieval.name, () => {
	let mockCallAgent: ReturnType<typeof vi.fn>;
	let deps: EvidenceRetrievalContextType;

	beforeEach(() => {
		mockCallAgent = vi.fn();
		deps = {
			useCogniteSdk: () => ({ project: "test-project" }) as CogniteClient,
			callEvidenceRetrievalAgent:
				mockCallAgent as EvidenceRetrievalContextType["callEvidenceRetrievalAgent"],
		};
	});

	it("returns null conversation while loading", () => {
		mockCallAgent.mockImplementation(() => new Promise(() => undefined));

		const { result } = renderHook(() => useEvidenceRetrieval(context), {
			wrapper: createWrapper(deps),
		});

		expect(result.current.isLoading).toBe(true);
		expect(result.current.conversation).toBeNull();
	});

	it("returns null conversation when the agent response has no messages", async () => {
		mockCallAgent.mockResolvedValue({ evidence, conversation: [] });

		const { result } = renderHook(() => useEvidenceRetrieval(context), {
			wrapper: createWrapper(deps),
		});

		await waitFor(() => {
			expect(result.current.isLoading).toBe(false);
			expect(result.current.data?.evidence).toEqual(evidence);
			expect(result.current.conversation).toBeNull();
		});
	});

	it("exposes agent conversation when retrieval succeeds", async () => {
		mockCallAgent.mockResolvedValue({ evidence, conversation });

		const { result } = renderHook(() => useEvidenceRetrieval(context), {
			wrapper: createWrapper(deps),
		});

		await waitFor(() => {
			expect(result.current.conversation).toHaveLength(2);
			expect(result.current.data?.evidence).toEqual(evidence);
		});
	});

	it("does not fetch when context is null", () => {
		const { result } = renderHook(() => useEvidenceRetrieval(null), {
			wrapper: createWrapper(deps),
		});

		expect(result.current.isLoading).toBe(false);
		expect(mockCallAgent).not.toHaveBeenCalled();
	});

	it("fetches again when refreshKey changes", async () => {
		mockCallAgent.mockResolvedValue({ evidence, conversation });

		const { rerender } = renderHook(
			({ refreshKey }: { refreshKey: number }) =>
				useEvidenceRetrieval(context, { refreshKey }),
			{ wrapper: createWrapper(deps), initialProps: { refreshKey: 0 } }
		);

		await waitFor(() => {
			expect(mockCallAgent).toHaveBeenCalledTimes(1);
		});

		rerender({ refreshKey: 1 });

		await waitFor(() => {
			expect(mockCallAgent).toHaveBeenCalledTimes(2);
		});
	});

	it("keeps conversation after the query is disabled", async () => {
		mockCallAgent.mockResolvedValue({ evidence, conversation });

		const { result, rerender } = renderHook(
			({ enabled }: { enabled: boolean }) =>
				useEvidenceRetrieval(enabled ? context : null, { enabled }),
			{
				wrapper: createWrapper(deps),
				initialProps: { enabled: true },
			}
		);

		await waitFor(() => {
			expect(result.current.conversation).toHaveLength(2);
		});

		rerender({ enabled: false });

		await waitFor(() => {
			expect(result.current.data).toBeUndefined();
			expect(result.current.conversation).toHaveLength(2);
		});
	});

	it("uses config.limits.agentResultStaleTimeMs for staleTime", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ agentResultStaleTimeMs: 123_456 })
		);
		mockCallAgent.mockResolvedValue({ evidence, conversation });
		const queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});

		renderHook(() => useEvidenceRetrieval(context), {
			wrapper: createWrapper(deps, queryClient),
		});

		await waitFor(() => {
			expect(mockCallAgent).toHaveBeenCalledTimes(1);
		});

		const query = queryClient
			.getQueryCache()
			.findAll({ queryKey: ["evidence-retrieval"] })[0];
		expect(query?.observers[0]?.options.staleTime).toBe(123_456);
	});
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
});
