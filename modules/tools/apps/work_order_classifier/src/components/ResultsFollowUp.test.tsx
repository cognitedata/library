import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ResultsFollowUp } from "./ResultsFollowUp";

function renderFollowUp(
	alreadyInEvalSet: boolean,
	onAddToEvalSet: () => void = vi.fn()
) {
	render(
		<ResultsFollowUp
			failureModeName="Leak"
			selectedWorkOrder={{ name: "WO-1" }}
			classificationField={null}
			evalSetSize={1}
			alreadyInEvalSet={alreadyInEvalSet}
			evalSetError={null}
			writingBack={false}
			writeBackResult={null}
			onAddToEvalSet={onAddToEvalSet}
			onDownloadEvalYaml={vi.fn()}
			onWriteBack={vi.fn()}
		/>
	);
}

describe("ResultsFollowUp", () => {
	it("describes the added-to-eval-set button for keyboard and screen reader users", () => {
		renderFollowUp(true);
		const button = screen.getByRole("button", { name: "Added to eval set" });
		const describedBy = button.getAttribute("aria-describedby");
		expect(describedBy).toBeTruthy();
		const description = describedBy
			? document.getElementById(describedBy)
			: null;
		expect(description).toHaveTextContent(
			"This work order is already in the eval set"
		);
		expect(button).toHaveAttribute("aria-disabled", "true");
	});

	it("ignores activation of the added-to-eval-set button", () => {
		const onAddToEvalSet = vi.fn();
		renderFollowUp(true, onAddToEvalSet);
		fireEvent.click(screen.getByRole("button", { name: "Added to eval set" }));
		expect(onAddToEvalSet).not.toHaveBeenCalled();
	});

	it("adds to the eval set when the work order is not yet in it", () => {
		const onAddToEvalSet = vi.fn();
		renderFollowUp(false, onAddToEvalSet);
		fireEvent.click(screen.getByRole("button", { name: "Add to eval set" }));
		expect(onAddToEvalSet).toHaveBeenCalledTimes(1);
	});
});
