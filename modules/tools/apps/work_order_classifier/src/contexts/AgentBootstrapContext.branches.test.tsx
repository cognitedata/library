import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
	AgentBootstrapProvider,
	useAgentBootstrapStatus,
} from "./AgentBootstrapContext";

function Probe() {
	const status = useAgentBootstrapStatus();
	return (
		<div>
			<span>{status.status}</span>
			<span>{status.retryToken}</span>
			<span>{status.message}</span>
			<button
				type="button"
				onClick={() => status.update({ status: "error", message: "nope" })}
			>
				Update
			</button>
			<button type="button" onClick={() => status.retry()}>
				Retry
			</button>
		</div>
	);
}

describe("AgentBootstrapContext", () => {
	it("updates status and retries", () => {
		render(
			<AgentBootstrapProvider>
				<Probe />
			</AgentBootstrapProvider>
		);
		expect(screen.getByText("idle")).toBeTruthy();
		fireEvent.click(screen.getByRole("button", { name: "Update" }));
		expect(screen.getByText("error")).toBeTruthy();
		expect(screen.getByText("nope")).toBeTruthy();
		fireEvent.click(screen.getByRole("button", { name: "Retry" }));
		expect(screen.getByText("idle")).toBeTruthy();
		expect(screen.getByText("1")).toBeTruthy();
	});

	it("throws outside the provider", () => {
		expect(() => render(<Probe />)).toThrow(/AgentBootstrapProvider/);
	});
});
