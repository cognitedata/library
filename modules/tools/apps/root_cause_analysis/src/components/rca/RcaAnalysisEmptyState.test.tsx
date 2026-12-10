import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { RcaAnalysisEmptyState } from "./RcaAnalysisEmptyState";

describe(RcaAnalysisEmptyState.name, () => {
	it("renders hydrating message with no action button", () => {
		render(<RcaAnalysisEmptyState variant="hydrating" />);

		expect(screen.getByText("Loading saved evidence…")).toBeInTheDocument();
		expect(screen.queryByRole("button")).not.toBeInTheDocument();
	});

	it("renders no-investigation message and Back to intake action", () => {
		const onAction = vi.fn();
		render(
			<RcaAnalysisEmptyState variant="no-investigation" onAction={onAction} />
		);

		expect(
			screen.getByText(
				"Start an investigation and complete data retrieval before RCA analysis."
			)
		).toBeInTheDocument();

		fireEvent.click(screen.getByRole("button", { name: "Back to intake" }));
		expect(onAction).toHaveBeenCalledTimes(1);
	});

	it("renders no-evidence message and Go to data retrieval action", () => {
		const onAction = vi.fn();
		render(<RcaAnalysisEmptyState variant="no-evidence" onAction={onAction} />);

		expect(
			screen.getByText(
				"No evidence corpus cached for this asset. Run data retrieval first."
			)
		).toBeInTheDocument();

		fireEvent.click(
			screen.getByRole("button", { name: "Go to data retrieval" })
		);
		expect(onAction).toHaveBeenCalledTimes(1);
	});
});
