import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { WorkflowStepChevron } from "./WorkflowStepChevron";
import type { WorkflowStep } from "./workflowSteps";

describe(WorkflowStepChevron.name, () => {
	it('sets aria-current="step" when the step is current', () => {
		renderChevron({ isCurrent: true, isNavigable: true });

		const button = screen.getByRole("button", { name: /data retrieval/i });
		expect(button).toHaveAttribute("aria-current", "step");
	});

	it("marks a non-navigable step as disabled with data-unreachable", () => {
		renderChevron({ isNavigable: false });

		const button = screen.getByRole("button", { name: /data retrieval/i });
		expect(button).toBeDisabled();
		expect(button).toHaveAttribute("data-unreachable", "");
		expect(button).not.toHaveAttribute("aria-current");
	});

	it("calls onSelect on click only when navigable", () => {
		const onSelectNavigable = vi.fn();
		const { unmount } = renderChevron({
			isNavigable: true,
			onSelect: onSelectNavigable,
		});

		fireEvent.click(screen.getByRole("button", { name: /data retrieval/i }));
		expect(onSelectNavigable).toHaveBeenCalledTimes(1);

		unmount();

		const onSelectUnreachable = vi.fn();
		renderChevron({
			isNavigable: false,
			onSelect: onSelectUnreachable,
		});

		fireEvent.click(screen.getByRole("button", { name: /data retrieval/i }));
		expect(onSelectUnreachable).not.toHaveBeenCalled();
	});

	it("shows the check icon for a completed non-current step", () => {
		const { container } = renderChevron({
			index: 1,
			isComplete: true,
			isCurrent: false,
			isNavigable: true,
		});

		expect(container.querySelector(".tabler-icon-check")).toBeInTheDocument();
		expect(screen.queryByText("2")).not.toBeInTheDocument();
	});

	it("shows the step number instead of the check icon when completed and current", () => {
		const { container } = renderChevron({
			index: 1,
			isComplete: true,
			isCurrent: true,
			isNavigable: true,
		});

		expect(
			container.querySelector(".tabler-icon-check")
		).not.toBeInTheDocument();
		expect(screen.getByText("2")).toBeInTheDocument();
	});
});

function StepIcon({ className }: { className?: string }) {
	return <svg data-testid="step-icon" className={className} />;
}

const STEP_FIXTURE: WorkflowStep = {
	id: "data",
	label: "Data Retrieval",
	page: "data-retrieval",
	icon: StepIcon,
};

function renderChevron(
	overrides: Partial<{
		step: WorkflowStep;
		index: number;
		totalSteps: number;
		isComplete: boolean;
		isCurrent: boolean;
		isNavigable: boolean;
		onSelect: () => void;
	}> = {}
) {
	return render(
		<ol>
			<WorkflowStepChevron
				step={STEP_FIXTURE}
				index={1}
				totalSteps={4}
				isComplete={false}
				isCurrent={false}
				isNavigable={true}
				onSelect={vi.fn()}
				{...overrides}
			/>
		</ol>
	);
}
