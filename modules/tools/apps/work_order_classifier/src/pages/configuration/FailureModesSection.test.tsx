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
	AlertDialog: ({
		children,
		open,
		onOpenChange,
	}: {
		children?: React.ReactNode;
		open?: boolean;
		onOpenChange?: (open: boolean) => void;
	}) =>
		open ? (
			<div data-testid="alert-dialog">
				<button type="button" onClick={() => onOpenChange?.(true)}>
					Keep delete dialog
				</button>
				<button type="button" onClick={() => onOpenChange?.(false)}>
					Dismiss delete dialog
				</button>
				{children}
			</div>
		) : null,
	AlertDialogContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogHeader: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogTitle: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogDescription: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogFooter: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogAction: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	AlertDialogCancel: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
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

import type { ConfigData } from "../../types";
import { FailureModesSection } from "./FailureModesSection";

function makeConfig(overrides: Partial<ConfigData> = {}): ConfigData {
	return {
		asset_classes: [],
		failure_modes: [],
		header_color: null,
		logo_url: null,
		header_text_color: null,
		model_space: null,
		model_external_id: null,
		model_version: null,
		asset_class_external_id: null,
		work_order_view_external_id: null,
		work_order_instance_space: null,
		work_order_text_fields: [],
		work_order_classification_field: null,
		work_order_lookup_fields: [],
		work_orders_query: null,
		path_to_asset_class_work_orders: null,
		work_orders_filter: null,
		last_updated: null,
		...overrides,
	};
}

describe("FailureModesSection", () => {
	it("renders a list of failure mode names and descriptions", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "Bearing related",
					relevant_asset_classes: ["Pump"],
					externalId: "fm1",
				},
				{
					name: "Corrosion",
					description: "Material degradation",
					relevant_asset_classes: [],
					externalId: "fm2",
				},
			],
		});
		render(
			<FailureModesSection
				config={config}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(screen.getByText("Bearing Failure")).toBeInTheDocument();
		expect(screen.getByText("Corrosion")).toBeInTheDocument();
	});

	it("renders the relevant asset classes for each failure mode as a comma-separated list", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: ["Pump", "Motor"],
					externalId: "fm1",
				},
			],
		});
		render(
			<FailureModesSection
				config={config}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(screen.getByText("Pump, Motor")).toBeInTheDocument();
	});

	it("shows empty state message when no failure modes exist", () => {
		render(
			<FailureModesSection
				config={makeConfig()}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(
			screen.getByText("No failure modes configured yet. Add one below.")
		).toBeInTheDocument();
	});

	it("renders the section description text", () => {
		render(
			<FailureModesSection
				config={makeConfig()}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(
			screen.getByText(
				"Failure modes used for classification. Optionally restrict by asset class."
			)
		).toBeInTheDocument();
	});

	it("adds a new failure mode when the add form is submitted", () => {
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={makeConfig()}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "Seal Leak" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "Seal is leaking" },
		});
		fireEvent.change(
			screen.getByLabelText("Relevant asset classes, comma-separated"),
			{
				target: { value: "Pump, Motor" },
			}
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(setConfig).toHaveBeenCalledOnce();
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		expect(updater(makeConfig()).failure_modes[0].externalId).toBe("seal_leak");
	});

	it("shows an externalId column in the table", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm_bearing",
				},
			],
		});
		render(
			<FailureModesSection
				config={config}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(
			screen.getByRole("columnheader", { name: "External ID" })
		).toBeInTheDocument();
		expect(screen.getByText("fm_bearing")).toBeInTheDocument();
	});

	it("rejects an add whose external ID duplicates an existing one (case-insensitive)", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm_bearing",
				},
			],
		});
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "Other" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode external ID"), {
			target: { value: "FM_Bearing" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "desc" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(setConfig).not.toHaveBeenCalled();
		expect(screen.getByText(/external ID .*already used/i)).toBeInTheDocument();
	});

	it("shows a validation error when name or description is empty", () => {
		render(
			<FailureModesSection
				config={makeConfig()}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();
	});

	it("does not add a duplicate failure mode name", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: null,
				},
			],
		});
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "bearing failure" },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "duplicate" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(setConfig).not.toHaveBeenCalled();
		expect(screen.getByText(/name .*already exists/i)).toBeInTheDocument();
	});

	it("calls setEditingFailureMode when the edit button is clicked", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
			],
		});
		const setEditingFailureMode = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={setEditingFailureMode}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Edit failure mode: Bearing Failure" })
		);
		expect(setEditingFailureMode).toHaveBeenCalledWith("Bearing Failure");
	});

	it("opens the delete confirmation dialog when the delete button is clicked", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
			],
		});
		render(
			<FailureModesSection
				config={config}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", {
				name: "Delete failure mode: Bearing Failure",
			})
		);
		expect(screen.getByTestId("alert-dialog")).toBeInTheDocument();
	});

	it("deletes a failure mode on confirmation", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
			],
		});
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", {
				name: "Delete failure mode: Bearing Failure",
			})
		);
		fireEvent.click(screen.getByRole("button", { name: "Delete" }));
		expect(setConfig).toHaveBeenCalledOnce();
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		expect(updater(config).failure_modes).toEqual([]);
	});

	it("treats a missing failure mode list as empty", () => {
		const config = makeConfig();
		render(
			<FailureModesSection
				config={{ ...config, failure_modes: undefined }}
				setConfig={vi.fn()}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(
			screen.getByText("No failure modes configured yet. Add one below.")
		).toBeInTheDocument();
	});

	it("saves an edited failure mode and leaves other rows unchanged", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "old",
					relevant_asset_classes: ["Pump"],
					externalId: "fm1",
				},
				{
					name: "Corrosion",
					description: "",
					relevant_asset_classes: [],
					externalId: null,
				},
			],
		});
		const setConfig = vi.fn();
		const setEditingFailureMode = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode="Bearing Failure"
				setEditingFailureMode={setEditingFailureMode}
			/>
		);
		expect(screen.getByText("All")).toBeInTheDocument();
		const inputs = screen.getAllByPlaceholderText(
			/name|description|asset classes/i
		);
		fireEvent.change(inputs[0], { target: { value: "  Bearing Wear  " } });
		fireEvent.change(inputs[1], { target: { value: "  Updated  " } });
		fireEvent.change(inputs[2], { target: { value: " Pump , , Motor " } });
		fireEvent.click(
			screen.getByRole("button", { name: "Save failure mode changes" })
		);
		expect(setEditingFailureMode).toHaveBeenCalledWith(null);
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		expect(updater(config).failure_modes).toEqual([
			{
				name: "Bearing Wear",
				description: "Updated",
				relevant_asset_classes: ["Pump", "Motor"],
				externalId: "fm1",
			},
			{
				name: "Corrosion",
				description: "",
				relevant_asset_classes: [],
				externalId: null,
			},
		]);
	});

	it("cancels editing and dismisses the delete dialog without deleting", () => {
		const config: React.ComponentProps<typeof FailureModesSection>["config"] = {
			...makeConfig(),
			failure_modes: [
				{
					name: "Bearing Failure",
					description: undefined,
					relevant_asset_classes: undefined,
					externalId: "fm1",
				},
			],
		};
		const setConfig = vi.fn();
		const setEditingFailureMode = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode="Bearing Failure"
				setEditingFailureMode={setEditingFailureMode}
			/>
		);
		fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
		expect(setEditingFailureMode).toHaveBeenCalledWith(null);

		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", {
				name: "Delete failure mode: Bearing Failure",
			})
		);
		fireEvent.click(screen.getByRole("button", { name: "Keep delete dialog" }));
		expect(screen.getAllByTestId("alert-dialog").length).toBeGreaterThan(0);
		fireEvent.click(
			screen.getByRole("button", { name: "Dismiss delete dialog" })
		);
		expect(setConfig).not.toHaveBeenCalled();
	});

	it("ignores a blank save and clears the add-form error after typing", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
			],
		});
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode="Bearing Failure"
				setEditingFailureMode={vi.fn()}
			/>
		);
		const editInputs = screen.getAllByRole("textbox");
		fireEvent.change(editInputs[0], { target: { value: "   " } });
		fireEvent.click(
			screen.getByRole("button", { name: "Save failure mode changes" })
		);
		expect(setConfig).not.toHaveBeenCalled();

		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();
		fireEvent.change(screen.getAllByLabelText("Failure mode name")[1], {
			target: { value: "Seal" },
		});
		expect(
			screen.queryByText("Name and description are required.")
		).not.toBeInTheDocument();
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		fireEvent.change(screen.getAllByLabelText("Failure mode description")[1], {
			target: { value: "Leaking" },
		});
		expect(
			screen.queryByText("Name and description are required.")
		).not.toBeInTheDocument();
	});

	it("stores a trimmed new failure mode and shows a warning for a blank add", () => {
		const setConfig = vi.fn();
		const config = makeConfig();
		render(
			<FailureModesSection
				config={{ ...config, failure_modes: undefined }}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "  Seal Leak  " },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "  Leaking seal  " },
		});
		fireEvent.change(
			screen.getByLabelText("Relevant asset classes, comma-separated"),
			{
				target: { value: " , Pump , , Motor " },
			}
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		expect(updater(config).failure_modes).toEqual([
			{
				name: "Seal Leak",
				description: "Leaking seal",
				relevant_asset_classes: ["Pump", "Motor"],
				externalId: "seal_leak",
			},
		]);

		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(
			screen.getByText("Name and description are required.")
		).toBeInTheDocument();
		expect(screen.getByTestId("alert")).toHaveAttribute(
			"data-variant",
			"warning"
		);
	});

	it("rejects a duplicate name after trimming and leaves the list unchanged", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: [],
					externalId: null,
				},
			],
		});
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Failure mode name"), {
			target: { value: "  Bearing Failure  " },
		});
		fireEvent.change(screen.getByLabelText("Failure mode description"), {
			target: { value: "again" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new failure mode" })
		);
		expect(setConfig).not.toHaveBeenCalled();
		expect(screen.getByText("Bearing Failure")).toBeInTheDocument();
		expect(screen.getByText(/name .*already exists/i)).toBeInTheDocument();
	});

	describe("inline edit uniqueness", () => {
		const twoModes = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "old",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
				{
					name: "Corrosion",
					description: "x",
					relevant_asset_classes: [],
					externalId: "fm2",
				},
			],
		});

		function renderEditing() {
			const setConfig = vi.fn();
			const setEditingFailureMode = vi.fn();
			render(
				<FailureModesSection
					config={twoModes}
					setConfig={setConfig}
					editingFailureMode="Bearing Failure"
					setEditingFailureMode={setEditingFailureMode}
				/>
			);
			return { setConfig, setEditingFailureMode };
		}

		it("rejects renaming to another mode's name (case-insensitive)", () => {
			const { setConfig, setEditingFailureMode } = renderEditing();
			fireEvent.change(screen.getAllByLabelText("Failure mode name")[0], {
				target: { value: "corrosion" },
			});
			fireEvent.click(
				screen.getByRole("button", { name: "Save failure mode changes" })
			);
			expect(setConfig).not.toHaveBeenCalled();
			expect(setEditingFailureMode).not.toHaveBeenCalled();
			expect(screen.getByText(/name .*already exists/i)).toBeInTheDocument();
		});

		it("rejects an external ID used by another mode (case-insensitive)", () => {
			const { setConfig } = renderEditing();
			fireEvent.change(
				screen.getAllByLabelText("Failure mode external ID")[0],
				{ target: { value: "FM2" } }
			);
			fireEvent.click(
				screen.getByRole("button", { name: "Save failure mode changes" })
			);
			expect(setConfig).not.toHaveBeenCalled();
			expect(
				screen.getByText(/external ID .*already used/i)
			).toBeInTheDocument();
		});

		it("persists an edited external ID and allows keeping its own name", () => {
			const { setConfig, setEditingFailureMode } = renderEditing();
			fireEvent.change(
				screen.getAllByLabelText("Failure mode external ID")[0],
				{ target: { value: "fm_new" } }
			);
			fireEvent.click(
				screen.getByRole("button", { name: "Save failure mode changes" })
			);
			expect(setEditingFailureMode).toHaveBeenCalledWith(null);
			const updater = setConfig.mock.calls[0][0] as (
				prev: ConfigData
			) => ConfigData;
			expect(updater(twoModes).failure_modes[0]).toEqual({
				name: "Bearing Failure",
				description: "old",
				relevant_asset_classes: [],
				externalId: "fm_new",
			});
		});
	});

	it("shows a dash for an empty description and coalesces the remaining mode on delete", () => {
		const config: React.ComponentProps<typeof FailureModesSection>["config"] = {
			...makeConfig(),
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "",
					relevant_asset_classes: [],
					externalId: "fm1",
				},
				{
					name: "Corrosion",
					description: undefined,
					relevant_asset_classes: undefined,
					externalId: null,
				},
			],
		};
		const setConfig = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode={null}
				setEditingFailureMode={vi.fn()}
			/>
		);
		expect(screen.getAllByText("—").length).toBeGreaterThan(0);
		expect(screen.getAllByText("All").length).toBeGreaterThan(0);

		fireEvent.click(
			screen.getByRole("button", {
				name: "Delete failure mode: Bearing Failure",
			})
		);
		fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
		expect(setConfig).not.toHaveBeenCalled();
		expect(screen.getByTestId("alert-dialog")).toBeInTheDocument();

		fireEvent.click(screen.getByRole("button", { name: "Delete" }));
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		expect(updater(makeConfig()).failure_modes).toEqual([
			{
				name: "Corrosion",
				description: "",
				relevant_asset_classes: [],
				externalId: null,
			},
		]);
	});

	it("does not save an edit when the description is blank", () => {
		const config = makeConfig({
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: ["Pump"],
					externalId: "fm1",
				},
			],
		});
		const setConfig = vi.fn();
		const setEditingFailureMode = vi.fn();
		render(
			<FailureModesSection
				config={config}
				setConfig={setConfig}
				editingFailureMode="Bearing Failure"
				setEditingFailureMode={setEditingFailureMode}
			/>
		);
		const inputs = screen.getAllByRole("textbox");
		fireEvent.change(inputs[2], { target: { value: "   " } });
		fireEvent.click(
			screen.getByRole("button", { name: "Save failure mode changes" })
		);
		expect(setConfig).not.toHaveBeenCalled();
		expect(setEditingFailureMode).not.toHaveBeenCalled();
	});
});
