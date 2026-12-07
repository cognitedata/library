import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
	AgentResolvingLoader,
	AgentResolvingLoaderCompact,
} from "./AgentResolvingLoader";

describe(AgentResolvingLoaderCompact.name, () => {
	it("renders the compact loader and merges custom className", () => {
		const { container } = render(
			<AgentResolvingLoaderCompact className="custom-compact" />
		);

		expect(container.firstElementChild).toHaveClass("custom-compact");
		expect(container.querySelector("svg")).toBeInTheDocument();
	});
});

describe(AgentResolvingLoader.name, () => {
	it("renders the default first status message when message is omitted", () => {
		render(<AgentResolvingLoader />);

		expect(screen.getByText("Analyzing failure modes…")).toBeInTheDocument();
	});

	it("renders an explicit message instead of statusMessages", () => {
		render(
			<AgentResolvingLoader
				message="Investigating seal failure…"
				statusMessages={["Fallback status"]}
			/>
		);

		expect(screen.getByText("Investigating seal failure…")).toBeInTheDocument();
		expect(screen.queryByText("Fallback status")).not.toBeInTheDocument();
	});

	it("falls back to custom statusMessages[0] when message is null", () => {
		render(
			<AgentResolvingLoader
				message={null}
				statusMessages={["Querying time series…", "Building cause map…"]}
			/>
		);

		expect(screen.getByText("Querying time series…")).toBeInTheDocument();
	});

	it("omits the status paragraph when display message is empty", () => {
		const { container, rerender } = render(<AgentResolvingLoader message="" />);
		expect(container.querySelector("p")).not.toBeInTheDocument();

		rerender(<AgentResolvingLoader statusMessages={[]} />);
		expect(container.querySelector("p")).not.toBeInTheDocument();
	});

	it("merges custom className onto the root container", () => {
		const { container } = render(
			<AgentResolvingLoader className="custom-loader" />
		);

		expect(container.firstElementChild).toHaveClass("custom-loader");
	});
});
