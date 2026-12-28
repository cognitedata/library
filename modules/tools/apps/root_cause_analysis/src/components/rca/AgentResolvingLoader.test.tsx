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
	it("renders the default status message when message is omitted or null", () => {
		const { rerender } = render(<AgentResolvingLoader />);
		expect(screen.getByText("Analyzing failure modes…")).toBeInTheDocument();

		rerender(<AgentResolvingLoader message={null} />);
		expect(screen.getByText("Analyzing failure modes…")).toBeInTheDocument();
	});

	it("renders an explicit message when provided", () => {
		render(<AgentResolvingLoader message="Investigating seal failure…" />);

		expect(screen.getByText("Investigating seal failure…")).toBeInTheDocument();
	});

	it("omits the status paragraph when display message is empty", () => {
		const { container } = render(<AgentResolvingLoader message="" />);
		expect(container.querySelector("p")).not.toBeInTheDocument();
	});

	it("merges custom className onto the root container", () => {
		const { container } = render(
			<AgentResolvingLoader className="custom-loader" />
		);

		expect(container.firstElementChild).toHaveClass("custom-loader");
	});
});
