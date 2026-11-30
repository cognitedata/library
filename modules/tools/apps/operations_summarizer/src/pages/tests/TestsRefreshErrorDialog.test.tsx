import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { TestsRefreshErrorDialog } from "./TestsRefreshErrorDialog";

describe("TestsRefreshErrorDialog", () => {
	it("is hidden without a message", () => {
		render(
			<TestsRefreshErrorDialog
				message={null}
				onRetry={vi.fn()}
				onClose={vi.fn()}
			/>
		);
		expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
	});

	it("shows the message and wires Retry and Close", () => {
		const onRetry = vi.fn();
		const onClose = vi.fn();
		render(
			<TestsRefreshErrorDialog
				message="Network down"
				onRetry={onRetry}
				onClose={onClose}
			/>
		);
		expect(screen.getByText("Network down")).toBeInTheDocument();
		fireEvent.click(screen.getByRole("button", { name: /^retry$/i }));
		expect(onRetry).toHaveBeenCalled();
		fireEvent.click(screen.getAllByRole("button", { name: /^close$/i })[0]);
		expect(onClose).toHaveBeenCalled();
	});
});
