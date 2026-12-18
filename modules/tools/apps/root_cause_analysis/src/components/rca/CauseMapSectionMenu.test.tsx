import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { CauseMapSectionMenu } from "./CauseMapSectionMenu";

describe(CauseMapSectionMenu.name, () => {
	it("opens menu on trigger click and displays 'View all' when showRejected is false", async () => {
		render(
			<CauseMapSectionMenu showRejected={false} onToggleRejected={vi.fn()} />
		);

		expect(screen.queryByText("View all")).toBeNull();
		await userEvent.click(screen.getByRole("button"));

		expect(screen.getByRole("menuitem", { name: "View all" })).toBeDefined();
	});

	it("displays 'Hide rejected' when showRejected is true", async () => {
		render(
			<CauseMapSectionMenu showRejected={true} onToggleRejected={vi.fn()} />
		);

		await userEvent.click(screen.getByRole("button"));

		expect(
			screen.getByRole("menuitem", { name: "Hide rejected" })
		).toBeDefined();
	});

	it("calls onToggleRejected and closes menu when menu item is clicked", async () => {
		const onToggleRejected = vi.fn();
		render(
			<CauseMapSectionMenu
				showRejected={false}
				onToggleRejected={onToggleRejected}
			/>
		);

		await userEvent.click(screen.getByRole("button"));
		await userEvent.click(screen.getByRole("menuitem", { name: "View all" }));

		expect(onToggleRejected).toHaveBeenCalledTimes(1);
		expect(screen.queryByRole("menuitem", { name: "View all" })).toBeNull();
	});
});
