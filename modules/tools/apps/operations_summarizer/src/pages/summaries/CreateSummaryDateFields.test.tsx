import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { CreateSummaryDateFields } from "./CreateSummaryDateFields";

describe("UX-01: CreateSummaryDateFields end-date adjusted notice", () => {
	it("renders a status message when endDateAdjusted is true", () => {
		render(
			<CreateSummaryDateFields
				startDate="2024-01-10"
				endDate="2024-01-10"
				onStartDateChange={vi.fn()}
				onEndDateChange={vi.fn()}
				endDateAdjusted={true}
			/>
		);

		const status = screen.getByRole("status");
		expect(status).toHaveTextContent(
			"End date updated to match the new start date"
		);
	});

	it("does not render a status message when endDateAdjusted is false or omitted", () => {
		render(
			<CreateSummaryDateFields
				startDate="2024-01-01"
				endDate="2024-01-03"
				onStartDateChange={vi.fn()}
				onEndDateChange={vi.fn()}
			/>
		);

		expect(screen.queryByRole("status")).not.toBeInTheDocument();
	});
});
