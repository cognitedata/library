import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// App config double so the input test supplies a fixed sample work order.
vi.mock("@/app-config/runtime", () => ({
	getAppConfig: () => ({
		sampleWorkOrders: [{ label: "Pump sample", text: "Replace the pump seal" }],
	}),
}));

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Textarea: (props: React.TextareaHTMLAttributes<HTMLTextAreaElement>) => (
		<textarea {...props} />
	),
	Select: ({
		children,
		onValueChange,
	}: {
		children: React.ReactNode;
		value?: string;
		onValueChange?: (value: string) => void;
	}) => (
		<div>
			<button type="button" onClick={() => onValueChange?.("Pump")}>
				Choose asset class
			</button>
			{children}
		</div>
	),
	SelectTrigger: ({
		children,
		id,
	}: {
		children: React.ReactNode;
		id?: string;
	}) => <div id={id}>{children}</div>,
	SelectValue: () => <span>value</span>,
	SelectContent: ({ children }: { children: React.ReactNode }) => (
		<div>{children}</div>
	),
	SelectItem: ({
		children,
		value,
	}: {
		children: React.ReactNode;
		value: string;
	}) => <div data-value={value}>{children}</div>,
}));

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		...props
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label htmlFor="work-order" {...props}>
			{children}
		</label>
	),
}));

import { ManualWorkOrderInput } from "./ManualWorkOrderInput";

function renderInput(
	overrides: Partial<React.ComponentProps<typeof ManualWorkOrderInput>> = {}
) {
	const props = {
		workOrderText: "",
		onWorkOrderTextChange: vi.fn(),
		assetClassNames: ["Unknown", "Pump"],
		selectedAssetClass: "Pump",
		onAssetClassChange: vi.fn(),
		canClassify: true,
		isClassifying: false,
		onClassify: vi.fn(),
		...overrides,
	};
	render(<ManualWorkOrderInput {...props} />);
	return props;
}

describe("ManualWorkOrderInput", () => {
	it("loads a sample, changes asset class, and classifies from the button", () => {
		const props = renderInput();
		fireEvent.click(
			screen.getByRole("button", { name: "Load sample: Pump sample" })
		);
		expect(props.onWorkOrderTextChange).toHaveBeenCalledWith(
			"Replace the pump seal"
		);
		fireEvent.change(screen.getByLabelText("Work order text input"), {
			target: { value: "typed" },
		});
		expect(props.onWorkOrderTextChange).toHaveBeenCalledWith("typed");
		fireEvent.click(screen.getByRole("button", { name: "Choose asset class" }));
		expect(props.onAssetClassChange).toHaveBeenCalledWith("Pump");
		fireEvent.click(screen.getByRole("button", { name: "Classify" }));
		expect(props.onClassify).toHaveBeenCalledOnce();
		expect(
			screen.queryByText(/generic failure modes/i)
		).not.toBeInTheDocument();
	});

	it("classifies on Ctrl or Meta Enter only when classification is allowed", () => {
		const props = renderInput();
		const input = screen.getByLabelText("Work order text input");
		fireEvent.keyDown(input, { key: "Enter", ctrlKey: true });
		fireEvent.keyDown(input, { key: "Enter", metaKey: true });
		fireEvent.keyDown(input, { key: "Enter" });
		fireEvent.keyDown(input, { key: "a", ctrlKey: true });
		expect(props.onClassify).toHaveBeenCalledTimes(2);
	});

	it("does not classify from the keyboard while disabled or in progress", () => {
		const blocked = renderInput({ canClassify: false });
		fireEvent.keyDown(screen.getByLabelText("Work order text input"), {
			key: "Enter",
			ctrlKey: true,
		});
		expect(blocked.onClassify).not.toHaveBeenCalled();
		expect(screen.getByRole("button", { name: "Classify" })).toBeDisabled();

		const busy = renderInput({ isClassifying: true });
		fireEvent.keyDown(screen.getAllByLabelText("Work order text input")[1], {
			key: "Enter",
			metaKey: true,
		});
		expect(busy.onClassify).not.toHaveBeenCalled();
		expect(
			screen.getByRole("button", { name: "Classifying..." })
		).toBeDisabled();
		expect(screen.getByText("Classifying...")).toBeInTheDocument();
	});

	it("gives the Classify button an accessible name that contains its visible text", () => {
		renderInput();
		const button = screen.getByRole("button", { name: /classify/i });
		expect(button).toHaveTextContent("Classify");
		expect(button).not.toHaveAttribute("aria-label");
	});

	it("renders keyboard hints with the foreground text colour for contrast", () => {
		renderInput();
		const keys = document.querySelectorAll("kbd");
		expect(keys).toHaveLength(2);
		for (const key of keys) expect(key).toHaveClass("text-foreground");
	});

	it("warns when the asset class is Unknown", () => {
		renderInput({ selectedAssetClass: "Unknown" });
		expect(screen.getByText(/generic failure modes/i)).toBeInTheDocument();
	});
});
