import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";
import { ResultsFollowUp } from "./ResultsFollowUp";

function renderFollowUp(
	alreadyInEvalSet: boolean,
	onAddToEvalSet: () => void = vi.fn(),
	overrides: Partial<React.ComponentProps<typeof ResultsFollowUp>> = {}
) {
	render(
		<ResultsFollowUp
			failureModeName="Leak"
			selectedWorkOrder={{ name: "WO-1" }}
			classificationField={null}
			evalSetSize={1}
			alreadyInEvalSet={alreadyInEvalSet}
			addingToEvalSet={false}
			evalSetError={null}
			writingBack={false}
			writeBackResult={null}
			writeBackError={null}
			onAddToEvalSet={onAddToEvalSet}
			onDownloadEvalYaml={vi.fn()}
			onWriteBack={vi.fn()}
			{...overrides}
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

	it("locks Add to eval set while a request is in flight", () => {
		const onAddToEvalSet = vi.fn();
		renderFollowUp(false, onAddToEvalSet, { addingToEvalSet: true });
		const button = screen.getByRole("button", {
			name: "Adding to eval set...",
		});
		expect(button).toBeDisabled();
		fireEvent.click(button);
		expect(onAddToEvalSet).not.toHaveBeenCalled();
	});

	it("hides write-back when the classification field is blank", () => {
		renderFollowUp(false, vi.fn(), { classificationField: "   " });
		expect(screen.queryByText("Write-back")).not.toBeInTheDocument();
	});

	it("shows write-back when the classification field is set", () => {
		renderFollowUp(false, vi.fn(), { classificationField: " failureMode " });
		expect(screen.getByText("Write-back")).toBeInTheDocument();
		expect(screen.getByText("Field: failureMode")).toBeInTheDocument();
	});

	it("shows the specific write-back error message", () => {
		renderFollowUp(false, vi.fn(), {
			classificationField: "failureMode",
			writeBackResult: "err",
			writeBackError: "403 Missing dataModelInstances:write",
		});
		expect(
			screen.getByText("403 Missing dataModelInstances:write")
		).toBeInTheDocument();
		expect(
			screen.queryByText("Update failed. Please try again.")
		).not.toBeInTheDocument();
	});

	it("falls back to a generic write-back error message", () => {
		renderFollowUp(false, vi.fn(), {
			classificationField: "failureMode",
			writeBackResult: "err",
		});
		expect(
			screen.getByText("Update failed. Please try again.")
		).toBeInTheDocument();
	});
});
