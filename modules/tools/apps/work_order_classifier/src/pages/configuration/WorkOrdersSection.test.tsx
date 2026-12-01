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
		...props
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<span {...props}>{children}</span>
	),
}));

// Component barrel double to isolate the unit under test.
vi.mock("../../components", () => ({
	SettingsRow: ({
		label,
		children,
	}: {
		label?: React.ReactNode;
		children?: React.ReactNode;
	}) => (
		<div>
			<span>{label}</span>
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

	it("parses comma-separated text fields into an array on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("name, description"), {
			target: { value: "name, description, longText" },
		});
		expect(updateConfig).toHaveBeenCalledWith("work_order_text_fields", [
			"name",
			"description",
			"longText",
		]);
	});

	it("filters out blank tokens when parsing comma-separated fields", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("name, description"), {
			target: { value: "name,  , description" },
		});
		expect(updateConfig).toHaveBeenCalledWith("work_order_text_fields", [
			"name",
			"description",
		]);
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

	it("parses comma-separated lookup fields into an array on change", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersSection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("externalId, name"), {
			target: { value: "externalId, name, title" },
		});
		expect(updateConfig).toHaveBeenCalledWith("work_order_lookup_fields", [
			"externalId",
			"name",
			"title",
		]);
	});
});
