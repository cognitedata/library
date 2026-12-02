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

const ADD_BUTTON = { name: "Add new failure mode" };
const SAVE_BUTTON = { name: "Save failure mode changes" };

describe("AddFailureModeForm", () => {
	it("shows a warning when name or description is blank and clears it on edit", () => {
		const onAdd = vi.fn(() => null);
		render(<AddFailureModeForm onAdd={onAdd} />);
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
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
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();

		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "x" },
		});
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});

	it("auto-slugs the external ID from the name until it is edited manually", () => {
		render(<AddFailureModeForm onAdd={vi.fn(() => null)} />);
		const name = screen.getByLabelText("Failure mode name");
		const externalId = screen.getByLabelText("Failure mode external ID");
		fireEvent.change(name, { target: { value: "Seal Leak (major)" } });
		expect(externalId).toHaveValue("seal_leak_major");

		fireEvent.change(externalId, { target: { value: "fm_custom" } });
		fireEvent.change(name, { target: { value: "Seal Leak v2" } });
		expect(externalId).toHaveValue("fm_custom");
	});

	it("requires an external ID without whitespace", () => {
		const onAdd = vi.fn(() => null);
		render(<AddFailureModeForm onAdd={onAdd} />);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "Seal" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "Leaking" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode external ID"), {
			target: { value: "   " },
		});
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
		expect(screen.getByText(/external ID is required/i)).toBeInTheDocument();

		fireEvent.change(screen.getByLabelText("Failure mode external ID"), {
			target: { value: "has space" },
		});
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
		expect(screen.getByText(/external ID is required/i)).toBeInTheDocument();
		expect(onAdd).not.toHaveBeenCalled();
	});

	it("trims fields, drops empty asset classes, passes the external ID, and resets the form", () => {
		const onAdd = vi.fn(() => null);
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
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
		expect(onAdd).toHaveBeenCalledWith(
			"Seal",
			"Leaking",
			["Pump", "Motor"],
			"seal"
		);
		expect(screen.getByLabelText("Failure mode name")).toHaveValue("");
		expect(screen.getByLabelText("Failure mode external ID")).toHaveValue("");
		expect(screen.getByLabelText("Failure mode description")).toHaveValue("");
		expect(
			screen.getByLabelText("Relevant asset classes, comma-separated")
		).toHaveValue("");
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});

	it("shows the error returned by onAdd and keeps the typed values", () => {
		const onAdd = vi.fn(() => "A failure mode named Seal already exists.");
		render(<AddFailureModeForm onAdd={onAdd} />);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "Seal" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "Leaking" },
		});
		fireEvent.click(screen.getByRole("button", ADD_BUTTON));
		expect(
			screen.getByText("A failure mode named Seal already exists.")
		).toBeInTheDocument();
		expect(screen.getByLabelText("Failure mode name")).toHaveValue("Seal");
	});
});

describe("FailureModeEditForm", () => {
	function renderEdit(
		onSave = vi.fn((): string | null => null),
		onCancel = vi.fn()
	) {
		render(
			<FailureModeEditForm
				name="Bearing"
				externalId="bearing"
				description="Old"
				relevantAssetClasses={["Pump", "Motor"]}
				onSave={onSave}
				onCancel={onCancel}
			/>
		);
		return { onSave, onCancel };
	}

	it("gives every input an explicit accessible name", () => {
		renderEdit();
		expect(
			screen.getByRole("textbox", { name: "Failure mode name" })
		).toHaveValue("Bearing");
		expect(
			screen.getByRole("textbox", { name: "Failure mode external ID" })
		).toHaveValue("bearing");
		expect(
			screen.getByRole("textbox", { name: "Failure mode description" })
		).toHaveValue("Old");
		expect(
			screen.getByRole("textbox", { name: "Relevant asset classes" })
		).toHaveValue("Pump, Motor");
	});

	it("does not save when name, external ID or description is blank", () => {
		const { onSave } = renderEdit();
		for (const label of [
			"Failure mode name",
			"Failure mode external ID",
			"Failure mode description",
		]) {
			const input = screen.getByLabelText(label);
			const original = (input as HTMLInputElement).value;
			fireEvent.change(input, { target: { value: "   " } });
			fireEvent.click(screen.getByRole("button", SAVE_BUTTON));
			fireEvent.change(input, { target: { value: original } });
		}
		expect(onSave).not.toHaveBeenCalled();
	});

	it("saves trimmed values including the external ID, and cancels", () => {
		const { onSave, onCancel } = renderEdit();
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: " Wear " },
		});
		fireEvent.change(screen.getByLabelText("Failure mode external ID"), {
			target: { value: " wear_id " },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: " New " },
		});
		fireEvent.change(screen.getByLabelText("Relevant asset classes"), {
			target: { value: "Valve, , " },
		});
		fireEvent.click(screen.getByRole("button", SAVE_BUTTON));
		expect(onSave).toHaveBeenCalledWith("Wear", "New", ["Valve"], "wear_id");
		fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
		expect(onCancel).toHaveBeenCalledOnce();
	});

	it("rejects an external ID containing whitespace", () => {
		const { onSave } = renderEdit();
		fireEvent.change(screen.getByLabelText("Failure mode external ID"), {
			target: { value: "has space" },
		});
		fireEvent.click(screen.getByRole("button", SAVE_BUTTON));
		expect(onSave).not.toHaveBeenCalled();
		expect(screen.getByText(/external ID is required/i)).toBeInTheDocument();
	});

	it("shows the error returned by onSave", () => {
		renderEdit(vi.fn(() => "External ID bearing is already used."));
		fireEvent.click(screen.getByRole("button", SAVE_BUTTON));
		expect(
			screen.getByText("External ID bearing is already used.")
		).toBeInTheDocument();
	});
});
