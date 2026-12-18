import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import {
	AgentAvailabilityContext,
	type AgentAvailabilityContextType,
	useAgentAvailability,
} from "./useAgentAvailability";

function createWrapper(
	deps: AgentAvailabilityContextType,
	queryClient?: QueryClient
) {
	const client =
		queryClient ??
		new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={client}>
			<AgentAvailabilityContext.Provider value={deps}>
				{children}
			</AgentAvailabilityContext.Provider>
		</QueryClientProvider>
	);
	return Wrapper;
}

function AvailabilityProbe() {
	const query = useAgentAvailability();
	return (
		<div>
			<span data-testid="loading">{String(query.isLoading)}</span>
			<span data-testid="ok">{String(query.data?.ok ?? "unset")}</span>
			<span data-testid="error">{query.error?.message ?? ""}</span>
		</div>
	);
}

describe(useAgentAvailability.name, () => {
	let mockUseCogniteSdk: ReturnType<typeof vi.fn>;
	let mockCheckAgentAvailability: ReturnType<typeof vi.fn>;
	let deps: AgentAvailabilityContextType;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(
			() => ({ project: "test-project" }) as CogniteClient
		);
		mockCheckAgentAvailability = vi.fn();
		deps = {
			useCogniteSdk:
				mockUseCogniteSdk as AgentAvailabilityContextType["useCogniteSdk"],
			checkAgentAvailability:
				mockCheckAgentAvailability as AgentAvailabilityContextType["checkAgentAvailability"],
		};
	});

	it("loads agent availability when sdk is ready", async () => {
		mockCheckAgentAvailability.mockResolvedValue({ ok: true, issues: [] });

		render(<AvailabilityProbe />, { wrapper: createWrapper(deps) });

		await waitFor(() => {
			expect(screen.getByTestId("ok").textContent).toBe("true");
		});
		expect(mockCheckAgentAvailability).toHaveBeenCalledWith({
			project: "test-project",
		});
	});

	it("does not call the service when sdk is missing", () => {
		mockUseCogniteSdk.mockReturnValue(undefined);

		render(<AvailabilityProbe />, { wrapper: createWrapper(deps) });

		expect(mockCheckAgentAvailability).not.toHaveBeenCalled();
		expect(screen.getByTestId("loading").textContent).toBe("false");
	});

	it("uses config.limits.agentResultStaleTimeMs for staleTime", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ agentResultStaleTimeMs: 123_456 })
		);
		mockCheckAgentAvailability.mockResolvedValue({ ok: true, issues: [] });
		const queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});

		render(<AvailabilityProbe />, {
			wrapper: createWrapper(deps, queryClient),
		});

		await waitFor(() => {
			expect(screen.getByTestId("ok").textContent).toBe("true");
		});

		const query = queryClient
			.getQueryCache()
			.findAll({ queryKey: ["agent-availability"] })[0];
		expect(query?.observers[0]?.options.staleTime).toBe(123_456);
	});
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
});
