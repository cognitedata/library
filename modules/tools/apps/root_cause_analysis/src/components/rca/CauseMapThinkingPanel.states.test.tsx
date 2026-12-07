import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { CauseMapLevel } from "@/stores/causeMapStore";
import { CauseMapThinkingPanel, Iso14224Header } from "./CauseMapThinkingPanel";

// Stubs animated loader child component to isolate panel state tests
vi.mock("@/components/rca/AgentResolvingLoader", () => ({
	AgentResolvingLoaderCompact: () => <div data-testid="thinking-loader" />,
}));

const LONG_REASON = "x".repeat(300);

const level: CauseMapLevel = {
	name: "Failure Mode",
	selectedKey: "e1",
	evaluations: [
		{ key: "e1", label: "Overload", relevant: true, reason: "High load" },
		{ key: "e2", label: "Corrosion", relevant: false, reason: LONG_REASON },
		{ key: "e3", label: "Fatigue", relevant: false, reason: "" },
	],
};

describe("CauseMapThinkingPanel states", () => {
	it("shows the compact loader at the frontier while the RCA agent runs", () => {
		render(
			<CauseMapThinkingPanel
				variant="live"
				levels={[]}
				isLoading
				rcaAgentRunning
			/>
		);

		expect(screen.getByTestId("thinking-loader")).toBeInTheDocument();
	});

	it("shows a skeleton instead of the loader at the frontier when the agent is not running", () => {
		render(
			<CauseMapThinkingPanel
				variant="live"
				levels={[level]}
				isLoading
				rcaAgentRunning={false}
			/>
		);

		expect(screen.queryByTestId("thinking-loader")).not.toBeInTheDocument();
	});

	it("shows a dash for empty sections and for levels without a chosen evaluation once the analysis is complete", () => {
		render(
			<CauseMapThinkingPanel
				variant="inspect"
				levels={[{ ...level, selectedKey: "missing" }]}
				isLoading={false}
				rcaAgentRunning={false}
			/>
		);

		expect(screen.getAllByText("—").length).toBeGreaterThanOrEqual(5);
	});

	it("truncates long reasons for the chosen evaluation", () => {
		render(
			<CauseMapThinkingPanel
				variant="inspect"
				levels={[
					{
						...level,
						evaluations: [
							{
								key: "e1",
								label: "Overload",
								relevant: true,
								reason: LONG_REASON,
							},
						],
					},
				]}
				isLoading={false}
				rcaAgentRunning={false}
			/>
		);

		expect(screen.getByText(/^x+…$/)).toHaveTextContent(`${"x".repeat(217)}…`);
	});

	it("lets the user show and hide the rejected evaluations from the section menu", () => {
		render(
			<CauseMapThinkingPanel
				variant="inspect"
				levels={[level]}
				isLoading={false}
				rcaAgentRunning={false}
			/>
		);
		expect(screen.queryByText("Corrosion")).not.toBeInTheDocument();

		fireEvent.click(screen.getByRole("button"));
		fireEvent.click(screen.getByRole("button", { name: "View all" }));

		expect(screen.getByText("Corrosion")).toBeInTheDocument();
		expect(screen.getByText("Fatigue")).toBeInTheDocument();
		expect(screen.getByText(/^x+…$/)).toHaveTextContent(`${"x".repeat(157)}…`);

		fireEvent.click(screen.getAllByRole("button")[0]);
		fireEvent.click(screen.getByRole("button", { name: "Hide rejected" }));

		expect(screen.queryByText("Corrosion")).not.toBeInTheDocument();
	});

	it("closes the section menu when the user clicks elsewhere", () => {
		render(
			<CauseMapThinkingPanel
				variant="inspect"
				levels={[level]}
				isLoading={false}
				rcaAgentRunning={false}
			/>
		);
		fireEvent.click(screen.getByRole("button"));
		expect(
			screen.getByRole("button", { name: "View all" })
		).toBeInTheDocument();

		fireEvent.mouseDown(document.body);

		expect(
			screen.queryByRole("button", { name: "View all" })
		).not.toBeInTheDocument();
	});

	it("offers no menu when a section has no rejected items to compare", () => {
		render(
			<CauseMapThinkingPanel
				variant="inspect"
				levels={[
					{
						...level,
						evaluations: [
							{
								key: "e1",
								label: "Overload",
								relevant: true,
								reason: "High load",
							},
						],
					},
				]}
				isLoading={false}
				rcaAgentRunning={false}
			/>
		);
		fireEvent.click(screen.getByRole("button"));
		fireEvent.click(screen.getByRole("button", { name: "View all" }));

		expect(screen.queryByText("Corrosion")).not.toBeInTheDocument();
	});
});

describe("CauseMapThinkingPanel live animation", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	function advance(ms: number) {
		act(() => {
			vi.advanceTimersByTime(ms);
		});
	}

	it("evaluates each option in turn, flashes the rejected ones and settles on the chosen one", () => {
		render(
			<CauseMapThinkingPanel
				variant="live"
				levels={[level]}
				isLoading
				rcaAgentRunning={false}
			/>
		);

		expect(screen.getByText("Overload")).toBeInTheDocument();
		expect(screen.getByText("Corrosion")).toBeInTheDocument();

		advance(1);
		expect(screen.getByText("Overload")).toBeInTheDocument();

		advance(400);
		expect(screen.getByText("High load")).toBeInTheDocument();

		advance(400);
		expect(screen.getByText("Corrosion")).toHaveClass("line-through");

		advance(1400);
		expect(screen.getByText("High load")).toBeInTheDocument();
		expect(screen.queryByText("Corrosion")).not.toBeInTheDocument();
		expect(screen.queryByText("Fatigue")).not.toBeInTheDocument();
	});

	it("restarts the animation when the level contents change", () => {
		const { rerender } = render(
			<CauseMapThinkingPanel
				variant="live"
				levels={[level]}
				isLoading
				rcaAgentRunning={false}
			/>
		);
		advance(3000);
		expect(screen.queryByText("Corrosion")).not.toBeInTheDocument();

		rerender(
			<CauseMapThinkingPanel
				variant="live"
				levels={[
					{
						...level,
						evaluations: [
							...level.evaluations,
							{ key: "e4", label: "Wear", relevant: false, reason: "" },
						],
					},
				]}
				isLoading
				rcaAgentRunning={false}
			/>
		);

		expect(screen.getByText("Wear")).toBeInTheDocument();
	});
});

describe(Iso14224Header.name, () => {
	it("calls onClose from the close button", () => {
		const onClose = vi.fn();
		render(<Iso14224Header onClose={onClose} className="extra" />);

		fireEvent.click(screen.getByRole("button"));

		expect(onClose).toHaveBeenCalledTimes(1);
	});
});
