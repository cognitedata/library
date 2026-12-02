import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Input: ({
		value,
		onChange,
		...props
	}: React.InputHTMLAttributes<HTMLInputElement>) => (
		<input value={value} onChange={onChange} {...props} />
	),
}));

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		htmlFor,
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label htmlFor={htmlFor}>{children}</label>
	),
}));

// Component barrel double to isolate the unit under test.
vi.mock("../../components", () => ({
	SettingsRow: ({
		label,
		description,
		htmlFor,
		children,
	}: {
		label?: React.ReactNode;
		description?: React.ReactNode;
		htmlFor?: string;
		children?: React.ReactNode;
	}) => (
		<div>
			<label htmlFor={htmlFor}>{label}</label>
			{description && <p>{description}</p>}
			{children}
		</div>
	),
}));

import type { ConfigData } from "../../types";
import { WorkOrdersSection } from "./WorkOrdersSection";

const baseConfig: ConfigData = {
	asset_classes: [],
	failure_modes: [],
	header_color: null,
	logo_url: null,
	header_text_color: null,
	model_space: null,
	model_external_id: null,
	model_version: null,
	asset_class_external_id: null,
	work_order_view_external_id: "WorkOrder",
	work_order_instance_space: "my-instance-space",
	work_order_text_fields: ["name", "description"],
	work_order_classification_field: "failureType",
	work_order_lookup_fields: ["externalId", "name"],
	work_orders_query: null,
	path_to_asset_class_work_orders: "asset,assetClass,name",
	path_to_asset_class_related_views: [
		{ space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
		{ space: "cdf_cdm", externalId: "CogniteAssetClass", version: "v1" },
	],
	work_orders_filter: null,
	last_updated: null,
};

describe("WorkOrdersSection", () => {
	it("renders current config values in all input fields", () => {
		render(<WorkOrdersSection config={baseConfig} updateConfig={vi.fn()} />);
		expect(screen.getByDisplayValue("my-instance-space")).toBeInTheDocument();
		expect(screen.getByDisplayValue("WorkOrder")).toBeInTheDocument();
		expect(
			screen.getByDisplayValue("asset,assetClass,name")
		).toBeInTheDocument();
		expect(screen.getByDisplayValue("failureType")).toBeInTheDocument();
	});

	it("displays array fields joined with ', '", () => {
		render(<WorkOrdersSection config={baseConfig} updateConfig={vi.fn()} />);
		expect(screen.getByDisplayValue("name, description")).toBeInTheDocument();
		expect(screen.getByDisplayValue("externalId, name")).toBeInTheDocument();
	});

	it("resolves every input by its visible label", () => {
		render(<WorkOrdersSection config={baseConfig} updateConfig={vi.fn()} />);
		expect(screen.getByLabelText("Work order instance space")).toHaveValue(
			"my-instance-space"
		);
		expect(screen.getByLabelText("Work order view")).toHaveValue("WorkOrder");
		expect(screen.getByLabelText("Path to asset class")).toHaveValue(
			"asset,assetClass,name"
		);
		expect(screen.getByLabelText("Text fields")).toHaveValue(
			"name, description"
		);
		expect(
			screen.getByLabelText("Classification write-back field")
		).toHaveValue("failureType");
		expect(screen.getByLabelText("Lookup fields")).toHaveValue(
			"externalId, name"
		);
		expect(screen.getByLabelText("Related views")).toHaveValue(
			"cdf_cdm:CogniteAsset/v1, cdf_cdm:CogniteAssetClass/v1"
		);
	});

	it("documents comma- or dot-separated asset class paths", () => {
		render(<WorkOrdersSection config={baseConfig} updateConfig={vi.fn()} />);
		expect(screen.getByText(/comma- or dot-separated/i)).toBeInTheDocument();
	});

	it("calls updateConfig with 'work_order_instance_space' on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("my-instance-space"), {
			target: { value: "new-space" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"work_order_instance_space",
			"new-space"
		);
	});

	it("calls updateConfig with 'work_order_view_external_id' on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("WorkOrder"), {
			target: { value: "NewView" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"work_order_view_external_id",
			"NewView"
		);
	});

	it("calls updateConfig with 'path_to_asset_class_work_orders' on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("asset,assetClass,name"), {
			target: { value: "assets,type" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"path_to_asset_class_work_orders",
			"assets,type"
		);
	});

	it("keeps typed commas and spaces while focused and commits the parsed list on blur", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		const input = screen.getByLabelText("Text fields");
		fireEvent.focus(input);
		fireEvent.change(input, { target: { value: "name, description," } });
		expect(input).toHaveValue("name, description,");
		fireEvent.change(input, { target: { value: "name, description, " } });
		expect(input).toHaveValue("name, description, ");
		fireEvent.change(input, { target: { value: "name, description, notes" } });
		expect(updateConfig).not.toHaveBeenCalled();
		fireEvent.blur(input);
		expect(updateConfig).toHaveBeenCalledWith("work_order_text_fields", [
			"name",
			"description",
			"notes",
		]);
	});

	it("filters out blank tokens when committing comma-separated fields", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		const input = screen.getByLabelText("Text fields");
		fireEvent.change(input, { target: { value: "name,  , description" } });
		fireEvent.blur(input);
		expect(updateConfig).toHaveBeenCalledWith("work_order_text_fields", [
			"name",
			"description",
		]);
	});

	it("commits comma-separated lookup fields on Enter", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		const input = screen.getByLabelText("Lookup fields");
		fireEvent.change(input, { target: { value: "externalId, name, title" } });
		expect(updateConfig).not.toHaveBeenCalled();
		fireEvent.keyDown(input, { key: "Enter" });
		expect(updateConfig).toHaveBeenCalledWith("work_order_lookup_fields", [
			"externalId",
			"name",
			"title",
		]);
	});

	it("does not call updateConfig on blur when nothing was typed", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		const input = screen.getByLabelText("Lookup fields");
		fireEvent.focus(input);
		fireEvent.blur(input);
		expect(updateConfig).not.toHaveBeenCalled();
	});

	it("commits edited Related views as view references on blur and ignores invalid entries", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		const input = screen.getByLabelText("Related views");
		fireEvent.change(input, {
			target: { value: "my_space:AssetView/v2, nonsense" },
		});
		expect(updateConfig).not.toHaveBeenCalled();
		fireEvent.blur(input);
		expect(updateConfig).toHaveBeenCalledWith(
			"path_to_asset_class_related_views",
			[{ space: "my_space", externalId: "AssetView", version: "v2" }]
		);
	});

	it("calls updateConfig with 'work_order_classification_field' on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("failureType"), {
			target: { value: "category" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"work_order_classification_field",
			"category"
		);
	});
});
