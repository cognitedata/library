import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { EmptyStateWithAction } from "./EmptyStateWithAction";
import { ErrorAlert } from "./ErrorAlert";
import { LoadingRow } from "./LoadingRow";

describe("status UI components", () => {
	describe(LoadingRow.name, () => {
		it("renders message with status role", () => {
			render(<LoadingRow message="Loading asset details…" />);

			expect(screen.getByRole("status")).toHaveTextContent(
				"Loading asset details…"
			);
		});
	});

	describe(ErrorAlert.name, () => {
		it("renders role alert with title and message", () => {
			render(
				<ErrorAlert
					title="Could not load asset details"
					message="Network timeout"
				/>
			);

			const alert = screen.getByRole("alert");
			expect(alert).toHaveTextContent("Could not load asset details");
			expect(alert).toHaveTextContent("Network timeout");
			expect(
				screen.queryByRole("button", { name: /retry/i })
			).not.toBeInTheDocument();
		});

		it("renders retry button and invokes onRetry", async () => {
			const onRetry = vi.fn();
			const user = userEvent.setup();

			render(
				<ErrorAlert
					title="Evidence retrieval failed"
					message="500 Internal Server Error"
					onRetry={onRetry}
				/>
			);

			await user.click(screen.getByRole("button", { name: /retry/i }));
			expect(onRetry).toHaveBeenCalledTimes(1);
		});
	});

	describe(EmptyStateWithAction.name, () => {
		it("renders message and action button", async () => {
			const onAction = vi.fn();
			const user = userEvent.setup();

			render(
				<EmptyStateWithAction
					message="No active investigation."
					actionLabel="Back to home"
					onAction={onAction}
				/>
			);

			expect(screen.getByText("No active investigation.")).toBeInTheDocument();
			await user.click(screen.getByRole("button", { name: "Back to home" }));
			expect(onAction).toHaveBeenCalledTimes(1);
		});
	});
});
