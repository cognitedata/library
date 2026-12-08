import "@testing-library/jest-dom/vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ServiceProvider } from "@/contexts/ServiceContext";
import {
	createMockAgents,
	createMockContainer,
} from "../hooks/__test-helpers__/createMockContainer";

// ---- Hoisted mocks ----

const mockEnsureDefaultAgent = vi.fn();
const mockUpdate = vi.fn();
let mockSdk: Record<string, unknown> | null = {};
let mockRetryToken = 0;

// useSDK reads the host shell SDK; ServiceProvider does not supply it.
vi.mock("@/utils/react", () => ({
	useSDK: () => ({ sdk: mockSdk }),
}));

// Bootstrap status is a mutable context with no value override; stubbing the hook keeps retryToken controllable.
vi.mock("@/contexts/AgentBootstrapContext", () => ({
	useAgentBootstrapStatus: () => ({
		update: mockUpdate,
		retryToken: mockRetryToken,
	}),
}));

import { AgentBootstrap } from "./AgentBootstrap";

let queryClient = new QueryClient();

function bootstrapTree() {
	const agents = createMockAgents();
	agents.ensureDefaultAgent = mockEnsureDefaultAgent;
	return (
		<QueryClientProvider client={queryClient}>
			<ServiceProvider container={createMockContainer({ agents })}>
				<AgentBootstrap />
			</ServiceProvider>
		</QueryClientProvider>
	);
}

function renderBootstrap() {
	return render(bootstrapTree());
}

// ---- Tests ----

describe("AgentBootstrap", () => {
	beforeEach(() => {
		mockSdk = {};
		mockRetryToken = 0;
		queryClient = new QueryClient();
		vi.clearAllMocks();
	});

	it("invalidates the agents list query when bootstrap succeeds, including on retry", async () => {
		mockEnsureDefaultAgent.mockResolvedValue({ externalId: "eid" });
		const invalidate = vi.spyOn(queryClient, "invalidateQueries");

		const { rerender } = renderBootstrap();
		await waitFor(() =>
			expect(invalidate).toHaveBeenCalledWith({
				queryKey: ["work-order-classifier", "agents"],
			})
		);

		invalidate.mockClear();
		mockRetryToken = 1;
		rerender(bootstrapTree());
		await waitFor(() =>
			expect(invalidate).toHaveBeenCalledWith({
				queryKey: ["work-order-classifier", "agents"],
			})
		);
	});

	it("does not invalidate the agents list query when bootstrap fails", async () => {
		mockEnsureDefaultAgent.mockRejectedValue(new Error("boom"));
		const invalidate = vi.spyOn(queryClient, "invalidateQueries");
		renderBootstrap();
		await waitFor(() =>
			expect(mockUpdate).toHaveBeenCalledWith(
				expect.objectContaining({ status: "error" })
			)
		);
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("renders nothing (returns null)", () => {
		mockEnsureDefaultAgent.mockResolvedValue({
			externalId: "eid",
		});
		const { container } = renderBootstrap();
		expect(container.firstChild).toBeNull();
	});

	it("immediately marks status as 'checking' when SDK is available", () => {
		mockEnsureDefaultAgent.mockResolvedValue({
			externalId: "eid",
		});
		renderBootstrap();
		expect(mockUpdate).toHaveBeenCalledWith(
			expect.objectContaining({ status: "checking" })
		);
	});

	it("sets status to 'exists' when ensureDefaultAgent reports agent already existed", async () => {
		mockEnsureDefaultAgent.mockResolvedValue({
			externalId: "eid",
		});
		renderBootstrap();
		await waitFor(() => {
			expect(mockUpdate).toHaveBeenCalledWith(
				expect.objectContaining({ status: "exists", agentExternalId: "eid" })
			);
		});
		expect(mockUpdate.mock.calls.at(-1)?.[0]).toMatchObject({
			status: "exists",
			agentExternalId: "eid",
		});
	});

	it("sets status to 'error' and includes the error message when ensureDefaultAgent rejects", async () => {
		mockEnsureDefaultAgent.mockRejectedValue(new Error("Network failure"));
		renderBootstrap();
		await waitFor(() => {
			expect(mockUpdate).toHaveBeenCalledWith(
				expect.objectContaining({ status: "error" })
			);
		});
		const errorCall = mockUpdate.mock.calls.find(
			(c) => c[0]?.status === "error"
		);
		expect(errorCall?.[0].message).toContain("Network failure");
	});

	it("does nothing when SDK is not available", async () => {
		mockSdk = null;
		renderBootstrap();
		await new Promise((r) => setTimeout(r, 50));
		expect(mockEnsureDefaultAgent).not.toHaveBeenCalled();
		expect(mockUpdate).not.toHaveBeenCalled();
	});

	it("re-runs bootstrap when retryToken changes (new render with incremented token)", async () => {
		mockEnsureDefaultAgent.mockResolvedValue({
			externalId: "eid",
		});

		const { rerender } = renderBootstrap();
		await waitFor(() =>
			expect(mockUpdate).toHaveBeenCalledWith(
				expect.objectContaining({ status: "exists" })
			)
		);

		vi.clearAllMocks();
		mockRetryToken = 1;
		rerender(bootstrapTree());

		await waitFor(() =>
			expect(mockUpdate).toHaveBeenCalledWith(
				expect.objectContaining({ status: "checking" })
			)
		);
		expect(mockEnsureDefaultAgent).toHaveBeenCalledTimes(1);
	});
});
