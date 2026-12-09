import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { useAgentAvailability } from "@/hooks/useAgentAvailability";
import { AgentAvailabilityGate } from "./AgentAvailabilityGate";

// Isolates gate unit test from real agent availability network checks
vi.mock("@/hooks/useAgentAvailability");

const mockUseAgentAvailability = vi.mocked(useAgentAvailability);

describe(AgentAvailabilityGate.name, () => {
	it("renders children when agents are available", () => {
		mockUseAgentAvailability.mockReturnValue({
			data: { ok: true, issues: [] },
			isLoading: false,
			isFetching: false,
			isError: false,
			error: null,
			refetch: vi.fn(),
		} as never);

		render(
			<AgentAvailabilityGate>
				<div>App content</div>
			</AgentAvailabilityGate>
		);

		expect(screen.getByText("App content")).toBeInTheDocument();
	});

	it("shows a blocking error when agents are unavailable", () => {
		mockUseAgentAvailability.mockReturnValue({
			data: {
				ok: false,
				issues: [{ kind: "missing", agentIds: ["agent_rca_analysis"] }],
			},
			isLoading: false,
			isFetching: false,
			isError: false,
			error: null,
			refetch: vi.fn(),
		} as never);

		render(
			<AgentAvailabilityGate>
				<div>App content</div>
			</AgentAvailabilityGate>
		);

		expect(screen.getByText("CDF agents unavailable")).toBeInTheDocument();
		expect(screen.getByText(/agent_rca_analysis/)).toBeInTheDocument();
		expect(screen.queryByText("App content")).not.toBeInTheDocument();
	});

	it("shows loading while the availability check runs", () => {
		mockUseAgentAvailability.mockReturnValue({
			data: undefined,
			isLoading: true,
			isFetching: true,
			isError: false,
			error: null,
			refetch: vi.fn(),
		} as never);

		render(
			<AgentAvailabilityGate>
				<div>App content</div>
			</AgentAvailabilityGate>
		);

		expect(screen.getByText("Checking CDF agents…")).toBeInTheDocument();
	});

	it("shows query failures when the availability check throws", () => {
		mockUseAgentAvailability.mockReturnValue({
			data: undefined,
			isLoading: false,
			isFetching: false,
			isError: true,
			error: new Error("CogniteClient not available"),
			refetch: vi.fn(),
		} as never);

		render(
			<AgentAvailabilityGate>
				<div>App content</div>
			</AgentAvailabilityGate>
		);

		expect(screen.getByText("CogniteClient not available")).toBeInTheDocument();
		expect(screen.queryByText("App content")).not.toBeInTheDocument();
	});

	it("retries the availability check when Retry is clicked", async () => {
		const refetch = vi.fn();
		mockUseAgentAvailability.mockReturnValue({
			data: {
				ok: false,
				issues: [{ kind: "request", message: "Agent lookup failed: 500" }],
			},
			isLoading: false,
			isFetching: false,
			isError: false,
			error: null,
			refetch,
		} as never);

		const user = userEvent.setup();
		render(
			<AgentAvailabilityGate>
				<div>App content</div>
			</AgentAvailabilityGate>
		);

		await user.click(screen.getByRole("button", { name: /retry/i }));
		expect(refetch).toHaveBeenCalled();
	});

	it("does not duplicate the Checking CDF agents branch", () => {
		const source = readFileSync(
			resolve(__dirname, "AgentAvailabilityGate.tsx"),
			"utf-8"
		);
		const matches = source.match(/Checking CDF agents/g) ?? [];
		expect(matches).toHaveLength(1);
	});
});
