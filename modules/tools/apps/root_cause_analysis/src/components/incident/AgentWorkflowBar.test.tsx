import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { createStoredSession, sessionKey } from "@/__mocks__/investigation";
import { useNavigation } from "@/hooks/useNavigation";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { AgentWorkflowBar } from "./AgentWorkflowBar";

// Provides controllable navigation state for workflow bar unit test
vi.mock("@/hooks/useNavigation");

const mockUseNavigation = vi.mocked(useNavigation);

function renderBar() {
	return render(
		<QueryClientProvider client={createTestQueryClient()}>
			<AgentWorkflowBar />
		</QueryClientProvider>
	);
}

describe(AgentWorkflowBar.name, () => {
	it("renders investigation workflow steps across full width", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({ currentPage: "analysis-rca" })
		);

		renderBar();
		expect(
			screen.getByRole("navigation", { name: "Investigation workflow" })
		).toBeInTheDocument();
		expect(screen.getByTestId("workflow-bar-container")).toHaveClass(
			"w-full",
			"px-6"
		);
		expect(screen.getByText("Equipment Overview")).toBeInTheDocument();
		expect(screen.getByText("Data Retrieval")).toBeInTheDocument();
		expect(screen.getByText("RCA Analysis")).toBeInTheDocument();
		expect(screen.getByText("Report Export")).toBeInTheDocument();
	});

	it("marks the current step and shows matching progress aria attributes", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({ currentPage: "analysis-rca" })
		);

		renderBar();

		const currentStep = screen.getByRole("button", { name: /RCA Analysis/i });
		expect(currentStep).toHaveAttribute("aria-current", "step");
		expect(currentStep).toHaveClass("bg-(--workflow-step-current-background)");
		expect(screen.getByText("Step 3 of 4")).toHaveClass("sr-only");
		expect(screen.getByTestId("workflow-progress")).toHaveStyle({
			width: "75%",
		});
		expect(
			screen.getByRole("progressbar", {
				name: "Investigation workflow progress",
			})
		).toHaveAttribute("aria-valuenow", "3");
		expect(
			screen.getByRole("button", { name: /Report Export/i })
		).toHaveAttribute("data-unreachable", "");
	});

	it("allows forward navigation when cached evidence and RCA exist", async () => {
		const user = userEvent.setup();
		const navigate = vi.fn();
		const fetchStoredSession = vi.fn(async () => createStoredSession());

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				currentPage: "equipment-overview",
				activeSessionKey: sessionKey,
				navigate,
				fetchStoredSession,
			})
		);

		renderBar();

		const rcaStep = await screen.findByRole("button", {
			name: /RCA Analysis/i,
		});
		await waitFor(() => expect(rcaStep).toBeEnabled());

		await user.click(rcaStep);
		expect(navigate).toHaveBeenCalledWith("analysis-rca");
	});

	it("confirms before starting a new RCA and respects cancel", async () => {
		const user = userEvent.setup();
		const resetFlow = vi.fn();
		mockUseNavigation.mockReturnValue(createMockNavigation({ resetFlow }));

		renderBar();

		await user.click(screen.getByRole("button", { name: "New RCA" }));
		expect(screen.getByRole("dialog")).toBeInTheDocument();
		expect(screen.getByText("Start a new RCA?")).toBeInTheDocument();
		expect(resetFlow).not.toHaveBeenCalled();

		await user.click(screen.getByRole("button", { name: "Cancel" }));
		expect(resetFlow).not.toHaveBeenCalled();
		expect(screen.queryByRole("dialog")).not.toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: "New RCA" }));
		await user.click(screen.getByRole("button", { name: "Start New RCA" }));
		expect(resetFlow).toHaveBeenCalledOnce();
	});
});
