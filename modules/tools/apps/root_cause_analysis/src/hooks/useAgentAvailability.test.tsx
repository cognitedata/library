import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
	AgentAvailabilityContext,
	type AgentAvailabilityContextType,
	useAgentAvailability,
} from "./useAgentAvailability";

function createWrapper(deps: AgentAvailabilityContextType) {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={queryClient}>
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
});
