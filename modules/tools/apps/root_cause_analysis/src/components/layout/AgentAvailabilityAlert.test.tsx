import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { AgentAvailabilityAlert } from "./AgentAvailabilityAlert";

describe(AgentAvailabilityAlert.name, () => {
	it("renders issue messages and retry action", async () => {
		const user = userEvent.setup();
		const onRetry = vi.fn();

		render(
			<AgentAvailabilityAlert
				issues={[{ kind: "request", message: "Agent lookup failed: 401" }]}
				queryErrorMessage="Network error"
				onRetry={onRetry}
			/>
		);

		expect(screen.getByRole("alert")).toBeInTheDocument();
		expect(screen.getByText("CDF agents unavailable")).toBeInTheDocument();
		expect(screen.getByText("Network error")).toBeInTheDocument();
		expect(screen.getByText("Agent lookup failed: 401")).toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: /retry/i }));
		expect(onRetry).toHaveBeenCalled();
	});
});
