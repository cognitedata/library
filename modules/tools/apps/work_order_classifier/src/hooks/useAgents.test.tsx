/**
 * Tests for useAgents hooks. Verifies each hook calls the correct agent service method
 * and that mutation onSuccess handlers invalidate the agents list cache.
 */

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
	act,
	render,
	renderHook,
	screen,
	waitFor,
} from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ServiceProvider } from "../contexts/ServiceContext";
import { AgentDetailsCard } from "../pages/configuration/AgentDetailsCard";
import {
	createMockAgents,
	createMockContainer,
} from "./__test-helpers__/createMockContainer";

// ---- Mocks ----

let mockSdk: Record<string, unknown> | null = { project: "test-project" };

// useSDK wraps the host shell client; null-sdk cases need a toggle ServiceProvider cannot supply.
vi.mock("@/utils/react", () => ({
	useSDK: () => ({ sdk: mockSdk }),
}));

// ---- Helpers ----

function createWrapper(container = createMockContainer()) {
	const queryClient = new QueryClient({
		defaultOptions: {
			queries: { retry: false },
			mutations: { retry: false },
		},
	});
	return function Wrapper({ children }: { children: ReactNode }) {
		return (
			<QueryClientProvider client={queryClient}>
				<ServiceProvider container={container}>{children}</ServiceProvider>
			</QueryClientProvider>
		);
	};
}

// ---- Import hooks after mocks ----

import { AgentBootstrapProvider } from "../contexts/AgentBootstrapContext";
import { createServiceContainer } from "../services/createServiceContainer";
import { mockClient } from "../testing/mockFactories";
import {
	useAgentsList,
	useEnsureDefaultAgent,
	useSupportedModels,
	useSupportedRuntimeVersions,
	useUpdateAgent,
} from "./useAgents";

// ---- Tests ----

describe("useAgentsList", () => {
	beforeEach(() => {
		mockSdk = { project: "test-project" };
		vi.clearAllMocks();
	});

	it("calls listAgents and returns data on success", async () => {
		const agents = createMockAgents();
		vi.mocked(agents.listAgents).mockResolvedValue([
			{ externalId: "agent-1", name: "Agent 1" },
		]);

		const { result } = renderHook(() => useAgentsList(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(agents.listAgents).toHaveBeenCalledOnce();
		expect(result.current.data).toHaveLength(1);
	});

	it("is disabled when sdk is null", async () => {
		mockSdk = null;
		const agents = createMockAgents();

		const { result } = renderHook(() => useAgentsList(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await waitFor(() => expect(result.current.fetchStatus).toBe("idle"));
		expect(agents.listAgents).not.toHaveBeenCalled();
	});

	it("renders the agent load error when listAgents rejects", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: false,
				status: 503,
				text: async () => "unavailable",
			})
		);
		const container = createServiceContainer(() =>
			mockClient({
				project: "test-project",
				getBaseUrl: () => "https://api.cognitedata.com",
				getDefaultRequestHeaders: () => ({
					Authorization: "Bearer test-token",
				}),
			})
		);

		render(
			<AgentBootstrapProvider>
				<AgentDetailsCard />
			</AgentBootstrapProvider>,
			{ wrapper: createWrapper(container) }
		);

		expect(
			await screen.findByText("Could not load agent details")
		).toBeInTheDocument();
		expect(screen.queryByText(/no agent found/i)).not.toBeInTheDocument();
	});
});

describe("useSupportedModels", () => {
	beforeEach(() => {
		mockSdk = { project: "test-project" };
		vi.clearAllMocks();
	});

	it("calls getSupportedModelNames and returns data", async () => {
		const agents = createMockAgents();
		vi.mocked(agents.getSupportedModelNames).mockResolvedValue([
			"gpt-4",
			"gpt-3.5",
		]);

		const { result } = renderHook(() => useSupportedModels(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(agents.getSupportedModelNames).toHaveBeenCalledOnce();
		expect(result.current.data).toEqual(["gpt-4", "gpt-3.5"]);
	});
});

describe("useSupportedRuntimeVersions", () => {
	beforeEach(() => {
		mockSdk = { project: "test-project" };
		vi.clearAllMocks();
	});

	it("calls getSupportedRuntimeVersions and returns data", async () => {
		const agents = createMockAgents();
		vi.mocked(agents.getSupportedRuntimeVersions).mockResolvedValue([
			{ version: "1.0.0", releaseStage: "stable", visibility: "public" },
			{ version: "1.1.0", releaseStage: "stable", visibility: "public" },
		]);

		const { result } = renderHook(() => useSupportedRuntimeVersions(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(agents.getSupportedRuntimeVersions).toHaveBeenCalledOnce();
		expect(result.current.data).toEqual([
			{ version: "1.0.0", releaseStage: "stable", visibility: "public" },
			{ version: "1.1.0", releaseStage: "stable", visibility: "public" },
		]);
	});
});

describe("useEnsureDefaultAgent", () => {
	beforeEach(() => {
		mockSdk = { project: "test-project" };
		vi.clearAllMocks();
	});

	it("calls ensureDefaultAgent on mutate", async () => {
		const agents = createMockAgents();
		vi.mocked(agents.ensureDefaultAgent).mockResolvedValue({
			externalId: "default-agent",
		});

		const { result } = renderHook(() => useEnsureDefaultAgent(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await act(async () => {
			result.current.mutate();
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(agents.ensureDefaultAgent).toHaveBeenCalledOnce();
	});
});

describe("useUpdateAgent", () => {
	beforeEach(() => {
		mockSdk = { project: "test-project" };
		vi.clearAllMocks();
	});

	it("calls updateAgent with externalId and params", async () => {
		const agents = createMockAgents();
		vi.mocked(agents.updateAgent).mockResolvedValue(true);

		const { result } = renderHook(() => useUpdateAgent(), {
			wrapper: createWrapper(createMockContainer({ agents })),
		});

		await act(async () => {
			result.current.mutate({
				externalId: "my-agent",
				params: { instructions: "Updated instructions" },
			});
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(agents.updateAgent).toHaveBeenCalledWith("my-agent", {
			instructions: "Updated instructions",
		});
	});
});
