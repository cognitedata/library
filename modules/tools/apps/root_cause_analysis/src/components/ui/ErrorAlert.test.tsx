import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { ErrorAlert } from "./ErrorAlert";

describe(ErrorAlert.name, () => {
	it("renders role alert with title, message, and children", () => {
		render(
			<ErrorAlert title="Failed to load" message="Request timed out">
				<span>Additional details</span>
			</ErrorAlert>
		);

		const alert = screen.getByRole("alert");
		expect(alert).toHaveTextContent("Failed to load");
		expect(alert).toHaveTextContent("Request timed out");
		expect(alert).toHaveTextContent("Additional details");
	});

	it("omits retry button when onRetry is not provided", () => {
		render(<ErrorAlert title="Error" message="Something went wrong" />);

		expect(
			screen.queryByRole("button", { name: /retry/i })
		).not.toBeInTheDocument();
	});

	it("renders retry button and calls onRetry on click", async () => {
		const onRetry = vi.fn();
		const user = userEvent.setup();

		render(
			<ErrorAlert
				title="Error"
				message="Something went wrong"
				onRetry={onRetry}
			/>
		);

		await user.click(screen.getByRole("button", { name: "Retry" }));
		expect(onRetry).toHaveBeenCalledTimes(1);
	});

	it("disables retry button when isRetrying is true", () => {
		render(
			<ErrorAlert
				title="Error"
				message="Something went wrong"
				onRetry={vi.fn()}
				isRetrying
			/>
		);

		expect(screen.getByRole("button", { name: "Retry" })).toBeDisabled();
	});

	it("renders custom retryLabel", () => {
		render(
			<ErrorAlert title="Error" onRetry={vi.fn()} retryLabel="Try again" />
		);

		expect(
			screen.getByRole("button", { name: "Try again" })
		).toBeInTheDocument();
	});

	it("renders alert and retry button in centered variant", async () => {
		const onRetry = vi.fn();
		const user = userEvent.setup();

		render(
			<ErrorAlert
				centered
				title="Centered error"
				message="Centered message"
				onRetry={onRetry}
				retryLabel="Reload"
			>
				<span>Centered child</span>
			</ErrorAlert>
		);

		const alert = screen.getByRole("alert");
		expect(alert).toHaveTextContent("Centered error");
		expect(alert).toHaveTextContent("Centered message");
		expect(alert).toHaveTextContent("Centered child");

		await user.click(screen.getByRole("button", { name: "Reload" }));
		expect(onRetry).toHaveBeenCalledTimes(1);
	});
});
