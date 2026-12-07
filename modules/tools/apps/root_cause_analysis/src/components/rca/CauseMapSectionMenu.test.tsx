import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { CauseMapSectionMenu } from "./CauseMapSectionMenu";

describe(CauseMapSectionMenu.name, () => {
	it("opens menu on trigger click and displays 'View all' when showRejected is false", () => {
		render(
			<CauseMapSectionMenu showRejected={false} onToggleRejected={vi.fn()} />
		);

		expect(screen.queryByText("View all")).toBeNull();
		fireEvent.click(screen.getByRole("button"));

		expect(screen.getByText("View all")).toBeDefined();
	});

	it("displays 'Hide rejected' when showRejected is true", () => {
		render(
			<CauseMapSectionMenu showRejected={true} onToggleRejected={vi.fn()} />
		);

		fireEvent.click(screen.getByRole("button"));

		expect(screen.getByText("Hide rejected")).toBeDefined();
	});

	it("calls onToggleRejected and closes menu when menu item is clicked", () => {
		const onToggleRejected = vi.fn();
		render(
			<CauseMapSectionMenu
				showRejected={false}
				onToggleRejected={onToggleRejected}
			/>
		);

		fireEvent.click(screen.getByRole("button"));
		fireEvent.click(screen.getByText("View all"));

		expect(onToggleRejected).toHaveBeenCalledTimes(1);
		expect(screen.queryByText("View all")).toBeNull();
	});

	it("closes menu when clicking outside", () => {
		render(
			<div>
				<CauseMapSectionMenu showRejected={false} onToggleRejected={vi.fn()} />
				<div data-testid="outside">Outside</div>
			</div>
		);

		fireEvent.click(screen.getByRole("button"));
		expect(screen.getByText("View all")).toBeDefined();

		fireEvent.mouseDown(screen.getByTestId("outside"));
		expect(screen.queryByText("View all")).toBeNull();
	});
});
