import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { checkAgentAvailability } from "@/services/agent/agentAvailabilityService";
import { useAgentAvailability } from "./useAgentAvailability";

// Isolates hook unit test from real CDF agent availability network calls
vi.mock("@/services/agent/agentAvailabilityService", () => ({
	checkAgentAvailability: vi.fn(),
}));

const mockUseCogniteSdk = vi.mocked(useCogniteSdk);
const mockCheckAgentAvailability = vi.mocked(checkAgentAvailability);

function createWrapper() {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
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
	beforeEach(() => {
		mockUseCogniteSdk.mockReturnValue({ project: "test-project" } as never);
		mockCheckAgentAvailability.mockReset();
	});

	it("loads agent availability when sdk is ready", async () => {
		mockCheckAgentAvailability.mockResolvedValue({ ok: true, issues: [] });

		render(<AvailabilityProbe />, { wrapper: createWrapper() });

		await waitFor(() => {
			expect(screen.getByTestId("ok").textContent).toBe("true");
		});
		expect(mockCheckAgentAvailability).toHaveBeenCalledWith({
			project: "test-project",
		});
	});

	it("does not call the service when sdk is missing", () => {
		mockUseCogniteSdk.mockReturnValue(undefined as never);

		render(<AvailabilityProbe />, { wrapper: createWrapper() });

		expect(mockCheckAgentAvailability).not.toHaveBeenCalled();
		expect(screen.getByTestId("loading").textContent).toBe("false");
	});
});
