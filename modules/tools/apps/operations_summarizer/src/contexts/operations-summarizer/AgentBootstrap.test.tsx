import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { getAppConfig } from "@/config/appConfig";
import { AgentBootstrap } from "@/contexts/operations-summarizer/AgentBootstrap";
import { CreateSummaryHeader } from "@/pages/summaries/CreateSummaryHeader";
import { CDFHelper } from "@/services/cdfHelper";
import { partialCogniteClient } from "@/test-utils/testDoubles";
import type { Agent } from "@/types/operations";

const { mutateAsync } = vi.hoisted(() => ({ mutateAsync: vi.fn() }));
let currentSdk = partialCogniteClient();

// Stub CdfClientContext to avoid initializing a real CogniteClient/auth flow in unit tests.
vi.mock("@/contexts/CdfClientContext", () => ({
	useCdfClient: () => ({
		sdk: currentSdk,
		isAuthLoading: false,
	}),
}));

// Stub useEnsureDefaultAgent to isolate AgentBootstrap from CDF agent creation mutations.
vi.mock("@/hooks/useAgentsCdf", () => ({
	useEnsureDefaultAgent: () => ({ mutateAsync }),
}));

function helperAgent(overrides: Partial<Agent> = {}): Agent {
	return {
		externalId: getAppConfig().agent.externalId,
		name: "Any display name",
		instructions: "agent instructions",
		...overrides,
	};
}

function mockAgentLists(...lists: Agent[][]) {
	const getAgents = vi.spyOn(CDFHelper.prototype, "getAgents");
	for (const agents of lists) {
		getAgents.mockResolvedValueOnce({ agents, invalidAgents: [] });
	}
	return getAgents;
}

function renderBootstrap() {
	const dispatch = vi.fn();
	const setAgents = vi.fn();
	const setSelectedAgent = vi.fn();
	render(
		<AgentBootstrap
			dispatch={dispatch}
			selectedAgent={null}
			setAgents={setAgents}
			setSelectedAgent={setSelectedAgent}
		/>
	);
	return { dispatch, setAgents, setSelectedAgent };
}

describe("AgentBootstrap", () => {
	beforeEach(() => {
		mutateAsync.mockReset();
		vi.spyOn(console, "error").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("selects the agent whose external id matches the config node", async () => {
		mockAgentLists([
			{ externalId: "other_agent", name: getAppConfig().agent.name },
			helperAgent(),
		]);
		const { setSelectedAgent } = renderBootstrap();

		await waitFor(() =>
			expect(setSelectedAgent).toHaveBeenCalledWith(
				getAppConfig().agent.externalId
			)
		);
		expect(mutateAsync).not.toHaveBeenCalled();
	});

	it("creates the agent when it is missing and the user has agents:write", async () => {
		const other: Agent = {
			externalId: "other_agent",
			name: getAppConfig().agent.name,
		};
		mockAgentLists([other], [other, helperAgent()]);
		vi.spyOn(CDFHelper.prototype, "canEditAgentConfig").mockResolvedValue(true);
		mutateAsync.mockResolvedValue(getAppConfig().agent.externalId);
		const { setSelectedAgent } = renderBootstrap();

		await waitFor(() =>
			expect(setSelectedAgent).toHaveBeenCalledWith(
				getAppConfig().agent.externalId
			)
		);
		expect(mutateAsync).toHaveBeenCalledTimes(1);
	});

	it("reports the missing agent without creating it when the user cannot write agents", async () => {
		mockAgentLists([]);
		vi.spyOn(CDFHelper.prototype, "canEditAgentConfig").mockResolvedValue(
			false
		);
		const { dispatch, setSelectedAgent } = renderBootstrap();

		await waitFor(() =>
			expect(dispatch).toHaveBeenCalledWith({
				type: "SET_AGENT_INIT_ERROR",
				payload: expect.stringContaining(getAppConfig().agent.externalId),
			})
		);
		expect(mutateAsync).not.toHaveBeenCalled();
		expect(setSelectedAgent).not.toHaveBeenCalled();
	});

	it("re-runs bootstrap when retryNonce increments after a transient failure (X16)", async () => {
		const getAgents = vi
			.spyOn(CDFHelper.prototype, "getAgents")
			.mockRejectedValueOnce(new Error("Network down"))
			.mockResolvedValueOnce({ agents: [helperAgent()], invalidAgents: [] });

		const dispatch = vi.fn();
		const setAgents = vi.fn();
		const setSelectedAgent = vi.fn();

		const { rerender } = render(
			<AgentBootstrap
				dispatch={dispatch}
				selectedAgent={null}
				setAgents={setAgents}
				setSelectedAgent={setSelectedAgent}
				retryNonce={0}
			/>
		);

		await waitFor(() =>
			expect(dispatch).toHaveBeenCalledWith({
				type: "SET_AGENT_INIT_ERROR",
				payload: "Network down",
			})
		);
		expect(setSelectedAgent).not.toHaveBeenCalled();

		rerender(
			<AgentBootstrap
				dispatch={dispatch}
				selectedAgent={null}
				setAgents={setAgents}
				setSelectedAgent={setSelectedAgent}
				retryNonce={1}
			/>
		);

		await waitFor(() =>
			expect(setSelectedAgent).toHaveBeenCalledWith(
				getAppConfig().agent.externalId
			)
		);
		expect(getAgents).toHaveBeenCalledTimes(2);
		expect(dispatch).toHaveBeenCalledWith({
			type: "SET_AGENT_INIT_ERROR",
			payload: null,
		});
	});

	it("renders a Retry button in CreateSummaryHeader agent error banner and invokes onRetryAgent (X16)", () => {
		const onRetryAgent = vi.fn();
		render(
			<CreateSummaryHeader
				hasSelectedAgent={false}
				agentError="Network down"
				generationError={null}
				onClose={vi.fn()}
				onRetryAgent={onRetryAgent}
			/>
		);

		const retryButton = screen.getByRole("button", { name: /retry/i });
		fireEvent.click(retryButton);
		expect(onRetryAgent).toHaveBeenCalledTimes(1);
	});

	it("does not re-run init when sdk reference flips without a retryNonce change (X13)", async () => {
		const getAgents = mockAgentLists([helperAgent()]);
		const dispatch = vi.fn();
		const setAgents = vi.fn();
		const setSelectedAgent = vi.fn();

		const { rerender } = render(
			<AgentBootstrap
				dispatch={dispatch}
				selectedAgent={null}
				setAgents={setAgents}
				setSelectedAgent={setSelectedAgent}
				retryNonce={0}
			/>
		);

		await waitFor(() =>
			expect(setSelectedAgent).toHaveBeenCalledWith(
				getAppConfig().agent.externalId
			)
		);
		expect(getAgents).toHaveBeenCalledTimes(1);

		currentSdk = partialCogniteClient();
		rerender(
			<AgentBootstrap
				dispatch={dispatch}
				selectedAgent={null}
				setAgents={setAgents}
				setSelectedAgent={setSelectedAgent}
				retryNonce={0}
			/>
		);

		await waitFor(() => expect(getAgents).toHaveBeenCalledTimes(1));
	});
});
