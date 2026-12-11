import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { RcaAnalysisErrorState } from "./RcaAnalysisErrorState";

describe(RcaAnalysisErrorState.name, () => {
	it("shows the error message and calls onRetry when Retry is clicked", () => {
		const onRetry = vi.fn();
		render(
			<RcaAnalysisErrorState
				message="Failed to run root cause analysis."
				onRetry={onRetry}
			/>
		);

		expect(
			screen.getByText("Failed to run root cause analysis.")
		).toBeInTheDocument();

		fireEvent.click(screen.getByRole("button", { name: "Retry" }));
		expect(onRetry).toHaveBeenCalledTimes(1);
	});
});
