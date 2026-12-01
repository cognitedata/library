import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import React from "react";
import { describe, expect, it, vi } from "vitest";

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Input: React.forwardRef<
		HTMLInputElement,
		React.InputHTMLAttributes<HTMLInputElement>
	>((props, ref) => <input ref={ref} {...props} />),
}));

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({
		children,
		variant,
		...props
	}: {
		children: React.ReactNode;
		variant?: string;
	} & React.HTMLAttributes<HTMLDivElement>) => (
		<div data-testid="alert" data-variant={variant} role="alert" {...props}>
			{children}
		</div>
	),
	AlertDescription: ({
		children,
		...props
	}: React.HTMLAttributes<HTMLSpanElement>) => (
		<span {...props}>{children}</span>
	),
}));

import { AddFailureModeForm, FailureModeEditForm } from "./FailureModeForms";

describe("AddFailureModeForm", () => {
	it("shows a warning when name or description is blank and clears it on edit", () => {
		const onAdd = vi.fn();
		render(<AddFailureModeForm onAdd={onAdd} />);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();
		expect(onAdd).not.toHaveBeenCalled();

		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "  " },
		});
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();

		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "Only description" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();

		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "x" },
		});
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});

	it("trims fields, drops empty asset classes, and resets the form", () => {
		const onAdd = vi.fn();
		render(<AddFailureModeForm onAdd={onAdd} />);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "  Seal  " },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "  Leaking  " },
		});
		fireEvent.change(
			screen.getByLabelText("Relevant asset classes, comma-separated"),
			{
				target: { value: " Pump , , Motor " },
			}
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(onAdd).toHaveBeenCalledWith("Seal", "Leaking", ["Pump", "Motor"]);
		expect(screen.getByLabelText("Failure mode name")).toHaveValue("");
		expect(screen.getByLabelText("Failure mode description")).toHaveValue("");
		expect(
			screen.getByLabelText("Relevant asset classes, comma-separated")
		).toHaveValue("");
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});
});

describe("FailureModeEditForm", () => {
	it("does not save when name or description is blank", () => {
		const onSave = vi.fn();
		render(
			<FailureModeEditForm
				name="Bearing"
				description="Old"
				relevantAssetClasses={[]}
				onSave={onSave}
				onCancel={vi.fn()}
			/>
		);
		const [nameInput] = screen.getAllByRole("textbox");
		fireEvent.change(nameInput, { target: { value: "   " } });
		fireEvent.click(
			screen.getByRole("button", { name: "Save failure mode changes" })
		);
		expect(onSave).not.toHaveBeenCalled();
	});

	it("saves trimmed values and cancels", () => {
		const onSave = vi.fn();
		const onCancel = vi.fn();
		render(
			<FailureModeEditForm
				name="Bearing"
				description="Old"
				relevantAssetClasses={["Pump", "Motor"]}
				onSave={onSave}
				onCancel={onCancel}
			/>
		);
		const [nameInput, descriptionInput, classesInput] =
			screen.getAllByRole("textbox");
		expect(classesInput).toHaveValue("Pump, Motor");
		fireEvent.change(nameInput, { target: { value: " Wear " } });
		fireEvent.change(descriptionInput, { target: { value: " New " } });
		fireEvent.change(classesInput, { target: { value: "Valve, , " } });
		fireEvent.click(
			screen.getByRole("button", { name: "Save failure mode changes" })
		);
		expect(onSave).toHaveBeenCalledWith("Wear", "New", ["Valve"]);
		fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
		expect(onCancel).toHaveBeenCalledOnce();
	});
});
