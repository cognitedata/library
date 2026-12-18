import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { EmptyStateWithAction } from "./EmptyStateWithAction";

describe(EmptyStateWithAction.name, () => {
	it("shows message and action label", () => {
		render(
			<EmptyStateWithAction
				message="No items found."
				actionLabel="Create item"
			/>
		);

		expect(screen.getByText("No items found.")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Create item" })
		).toBeInTheDocument();
	});

	it("calls onAction when button is clicked", async () => {
		const onAction = vi.fn();
		const user = userEvent.setup();

		render(
			<EmptyStateWithAction
				message="No items found."
				actionLabel="Create item"
				onAction={onAction}
			/>
		);

		await user.click(screen.getByRole("button", { name: "Create item" }));
		expect(onAction).toHaveBeenCalledTimes(1);
	});

	it("does not crash when clicked without onAction", async () => {
		const user = userEvent.setup();

		render(
			<EmptyStateWithAction
				message="No items found."
				actionLabel="Create item"
			/>
		);

		await expect(
			user.click(screen.getByRole("button", { name: "Create item" }))
		).resolves.toBeUndefined();
	});
});
