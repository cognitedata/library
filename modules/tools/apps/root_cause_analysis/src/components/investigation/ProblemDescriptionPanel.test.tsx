import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { ProblemDescriptionPanel } from "./ProblemDescriptionPanel";

describe(ProblemDescriptionPanel.name, () => {
	it("renders labeled problem text in a panel", () => {
		render(<ProblemDescriptionPanel description="High vibration on bearing" />);

		expect(screen.getByText("Problem description")).toBeInTheDocument();
		expect(screen.getByText("High vibration on bearing")).toBeInTheDocument();
		expect(
			screen.getByText("High vibration on bearing").closest(".border-dashed")
		).toBeInTheDocument();
	});

	it("returns null for blank descriptions", () => {
		const { container } = render(<ProblemDescriptionPanel description="   " />);

		expect(container).toBeEmptyDOMElement();
	});

	it("returns null for missing or null descriptions", () => {
		const { container: undefinedContainer } = render(
			<ProblemDescriptionPanel description={undefined} />
		);
		const { container: nullContainer } = render(
			<ProblemDescriptionPanel description={null} />
		);

		expect(undefinedContainer).toBeEmptyDOMElement();
		expect(nullContainer).toBeEmptyDOMElement();
	});
});
