import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";
import type { WorkOrder } from "../../types";

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Input: (props: React.InputHTMLAttributes<HTMLInputElement>) => (
		<input {...props} />
	),
}));

// Aura alert doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({ children }: { children: React.ReactNode }) => (
		<div role="alert">{children}</div>
	),
	AlertTitle: ({ children }: { children: React.ReactNode }) => (
		<strong>{children}</strong>
	),
	AlertDescription: ({ children }: { children: React.ReactNode }) => (
		<span>{children}</span>
	),
}));

// Component barrel double to isolate lookup from the details card.
vi.mock("../../components", () => ({
	SelectedWorkOrderDetails: ({
		workOrder,
		onClassify,
		onClear,
		isClassifying,
	}: {
		workOrder: WorkOrder;
		onClassify: () => void;
		onClear: () => void;
		isClassifying: boolean;
	}) => (
		<div>
			<span>{workOrder.name}</span>
			<span>{isClassifying ? "classifying" : "idle"}</span>
			<button type="button" onClick={onClassify}>
				Classify selected
			</button>
			<button type="button" onClick={onClear}>
				Clear selected
			</button>
		</div>
	),
}));

import { LookupWorkOrderInput } from "./LookupWorkOrderInput";

function renderLookup(
	overrides: Partial<React.ComponentProps<typeof LookupWorkOrderInput>> = {}
) {
	const props = {
		workOrderId: "WO-1",
		fetchError: null as string | null,
		onWorkOrderIdChange: vi.fn(),
		canFetch: true,
		isFetching: false,
		onFetch: vi.fn(),
		selectedWorkOrder: null as WorkOrder | null,
		onClassify: vi.fn(),
		onClear: vi.fn(),
		isClassifying: false,
		...overrides,
	};
	render(<LookupWorkOrderInput {...props} />);
	return props;
}

describe("LookupWorkOrderInput", () => {
	it("fetches on click and on Enter when a fetch is allowed", () => {
		const props = renderLookup();
		const input = screen.getByLabelText("Work order ID for lookup");
		fireEvent.change(input, { target: { value: "WO-2" } });
		expect(props.onWorkOrderIdChange).toHaveBeenCalledWith("WO-2");
		fireEvent.keyDown(input, { key: "Enter" });
		fireEvent.keyDown(input, { key: "a" });
		fireEvent.click(screen.getByRole("button", { name: "Fetch" }));
		expect(props.onFetch).toHaveBeenCalledTimes(2);
		expect(screen.queryByText("WO name")).not.toBeInTheDocument();
	});

	it("does not fetch while disabled or already fetching", () => {
		const blocked = renderLookup({ canFetch: false });
		fireEvent.keyDown(screen.getByLabelText("Work order ID for lookup"), {
			key: "Enter",
		});
		expect(blocked.onFetch).not.toHaveBeenCalled();
		expect(screen.getByRole("button", { name: "Fetch" })).toBeDisabled();

		renderLookup({ isFetching: true });
		fireEvent.keyDown(screen.getAllByLabelText("Work order ID for lookup")[1], {
			key: "Enter",
		});
		expect(screen.getByRole("button", { name: "Fetching..." })).toBeDisabled();
	});

	it("does not fetch when the work order ID is blank", () => {
		const props = renderLookup({ workOrderId: "   " });
		fireEvent.keyDown(screen.getByLabelText("Work order ID for lookup"), {
			key: "Enter",
		});
		expect(props.onFetch).not.toHaveBeenCalled();
		expect(screen.getByRole("button", { name: "Fetch" })).toBeDisabled();
	});

	it("renders the fetch error as an error alert", () => {
		renderLookup({ fetchError: 'No matching work order found for "WO-9".' });
		expect(screen.getByRole("alert")).toHaveTextContent("Fetch failed");
		expect(screen.getByRole("alert")).toHaveTextContent(
			'No matching work order found for "WO-9".'
		);
	});

	it("renders no alert without a fetch error", () => {
		renderLookup();
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});

	it("renders the Enter key hint with the foreground text colour for contrast", () => {
		renderLookup();
		expect(document.querySelector("kbd")).toHaveClass("text-foreground");
	});

	it("shows the selected work order and forwards classify and clear", () => {
		const props = renderLookup({
			selectedWorkOrder: { name: "WO name", externalId: "wo-1" },
			isClassifying: true,
		});
		expect(screen.getByText("WO name")).toBeInTheDocument();
		expect(screen.getByText("classifying")).toBeInTheDocument();
		fireEvent.click(screen.getByRole("button", { name: "Classify selected" }));
		fireEvent.click(screen.getByRole("button", { name: "Clear selected" }));
		expect(props.onClassify).toHaveBeenCalledOnce();
		expect(props.onClear).toHaveBeenCalledOnce();
	});
});
