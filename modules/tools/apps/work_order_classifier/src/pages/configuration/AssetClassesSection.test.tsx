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
	}: {
		children?: React.ReactNode;
		open?: boolean;
	}) => (open ? <div data-testid="alert-dialog">{children}</div> : null),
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
import { AssetClassesSection } from "./AssetClassesSection";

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

describe("AssetClassesSection", () => {
	it("renders a list of asset class names", () => {
		const config = makeConfig({
			asset_classes: [
				{ name: "Pump", description: "Industrial pump", externalId: null },
				{ name: "Motor", description: "Electric motor", externalId: null },
			],
		});
		render(
			<AssetClassesSection
				config={config}
				setConfig={vi.fn()}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		expect(screen.getByText("Pump")).toBeInTheDocument();
		expect(screen.getByText("Motor")).toBeInTheDocument();
	});

	it("shows empty state message when no asset classes exist", () => {
		render(
			<AssetClassesSection
				config={makeConfig()}
				setConfig={vi.fn()}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		expect(
			screen.getByText("No asset classes configured yet. Add one below.")
		).toBeInTheDocument();
	});

	it("adds a new asset class when the add form is submitted", () => {
		const setConfig = vi.fn();
		render(
			<AssetClassesSection
				config={makeConfig()}
				setConfig={setConfig}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Asset class name"), {
			target: { value: "Valve" },
		});
		fireEvent.change(screen.getByLabelText("Asset class description"), {
			target: { value: "Control valve" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new asset class" })
		);
		expect(setConfig).toHaveBeenCalledOnce();
	});

	it("shows a validation error when the add form is submitted with an empty name", () => {
		render(
			<AssetClassesSection
				config={makeConfig()}
				setConfig={vi.fn()}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Add new asset class" })
		);
		expect(
			screen.getByText("Asset class name is required.")
		).toBeInTheDocument();
	});

	it("does not add a duplicate asset class name", () => {
		const config = makeConfig({
			asset_classes: [{ name: "Pump", description: "", externalId: null }],
		});
		const setConfig = vi.fn();
		render(
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.change(screen.getByLabelText("Asset class name"), {
			target: { value: "Pump" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Add new asset class" })
		);
		expect(setConfig).not.toHaveBeenCalled();
	});

	it("calls setEditingAssetClass when the edit button is clicked", () => {
		const config = makeConfig({
			asset_classes: [{ name: "Pump", description: "desc", externalId: null }],
		});
		const setEditingAssetClass = vi.fn();
		render(
			<AssetClassesSection
				config={config}
				setConfig={vi.fn()}
				editingAssetClass={null}
				setEditingAssetClass={setEditingAssetClass}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Edit asset class: Pump" })
		);
		expect(setEditingAssetClass).toHaveBeenCalledWith("Pump");
	});

	it("saves edited asset class and cascades rename to failure mode relevant_asset_classes", () => {
		const setConfig = vi.fn();
		const config = makeConfig({
			asset_classes: [
				{ name: "Pump", description: "Industrial pump", externalId: null },
			],
			failure_modes: [
				{
					name: "Bearing Failure",
					description: "desc",
					relevant_asset_classes: ["Pump"],
					externalId: null,
				},
			],
		});
		render(
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass="Pump"
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.change(screen.getAllByLabelText("Asset class name")[0], {
			target: { value: "Compressor" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Save asset class changes" })
		);

		expect(setConfig).toHaveBeenCalledOnce();
		const updater = setConfig.mock.calls[0][0];
		const result = updater({ ...config });
		expect(result.asset_classes[0].name).toBe("Compressor");
		expect(result.failure_modes[0].relevant_asset_classes).toEqual([
			"Compressor",
		]);
	});

	it("rejects an inline rename to another asset class name (case-insensitive)", () => {
		const setConfig = vi.fn();
		const setEditingAssetClass = vi.fn();
		const config = makeConfig({
			asset_classes: [
				{ name: "Pump", description: "", externalId: null },
				{ name: "Motor", description: "", externalId: null },
			],
		});
		render(
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass="Pump"
				setEditingAssetClass={setEditingAssetClass}
			/>
		);
		fireEvent.change(screen.getAllByLabelText("Asset class name")[0], {
			target: { value: "motor" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Save asset class changes" })
		);
		expect(setConfig).not.toHaveBeenCalled();
		expect(setEditingAssetClass).not.toHaveBeenCalled();
		expect(screen.getByText(/already exists/i)).toBeInTheDocument();
	});

	it("allows an inline edit that only changes the casing of its own name", () => {
		const setConfig = vi.fn();
		const config = makeConfig({
			asset_classes: [{ name: "Pump", description: "", externalId: null }],
		});
		render(
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass="Pump"
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.change(screen.getAllByLabelText("Asset class name")[0], {
			target: { value: "PUMP" },
		});
		fireEvent.click(
			screen.getByRole("button", { name: "Save asset class changes" })
		);
		expect(setConfig).toHaveBeenCalledOnce();
	});

	it("cascades a delete into failure_modes[*].relevant_asset_classes", () => {
		const setConfig = vi.fn();
		const config = makeConfig({
			asset_classes: [
				{ name: "Pump", description: "", externalId: null },
				{ name: "Motor", description: "", externalId: null },
			],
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
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Delete asset class: Pump" })
		);
		fireEvent.click(screen.getByRole("button", { name: "Delete" }));
		const updater = setConfig.mock.calls[0][0] as (
			prev: ConfigData
		) => ConfigData;
		const result = updater(config);
		expect(result.asset_classes.map((a) => a.name)).toEqual(["Motor"]);
		expect(result.failure_modes[0].relevant_asset_classes).toEqual(["Motor"]);
	});

	it("opens the delete confirmation dialog when the delete button is clicked", () => {
		const config = makeConfig({
			asset_classes: [{ name: "Pump", description: "desc", externalId: null }],
		});
		render(
			<AssetClassesSection
				config={config}
				setConfig={vi.fn()}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Delete asset class: Pump" })
		);
		expect(screen.getByTestId("alert-dialog")).toBeInTheDocument();
	});

	it("deletes an asset class on confirmation", () => {
		const config = makeConfig({
			asset_classes: [{ name: "Pump", description: "desc", externalId: null }],
		});
		const setConfig = vi.fn();
		render(
			<AssetClassesSection
				config={config}
				setConfig={setConfig}
				editingAssetClass={null}
				setEditingAssetClass={vi.fn()}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: "Delete asset class: Pump" })
		);
		fireEvent.click(screen.getByRole("button", { name: "Delete" }));
		expect(setConfig).toHaveBeenCalledOnce();
	});
});
