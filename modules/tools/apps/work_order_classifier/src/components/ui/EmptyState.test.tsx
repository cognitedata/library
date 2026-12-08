import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { mockIcon } from "../../testing/mockFactories";

import { EmptyState } from "./EmptyState";

describe("EmptyState", () => {
	it("renders title and description", () => {
		render(<EmptyState title="No items" description="Nothing to show here" />);
		expect(screen.getByText("No items")).toBeInTheDocument();
		expect(screen.getByText("Nothing to show here")).toBeInTheDocument();
	});

	it("renders icon when provided", () => {
		render(<EmptyState title="Empty" icon={mockIcon("empty-icon")} />);
		expect(screen.getByTestId("empty-icon")).toBeInTheDocument();
	});

	it("renders action when provided", () => {
		render(
			<EmptyState
				title="Empty"
				action={<button type="button">Do Something</button>}
			/>
		);
		expect(
			screen.getByRole("button", { name: "Do Something" })
		).toBeInTheDocument();
	});
});
