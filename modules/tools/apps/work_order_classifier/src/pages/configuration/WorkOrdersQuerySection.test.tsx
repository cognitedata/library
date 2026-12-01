import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Collapsible: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	CollapsibleTrigger: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	CollapsibleContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	Textarea: ({
		value,
		onChange,
		...props
	}: React.TextareaHTMLAttributes<HTMLTextAreaElement>) => (
		<textarea value={value} onChange={onChange} {...props} />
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
import { WorkOrdersQuerySection } from "./WorkOrdersQuerySection";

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
	work_order_view_external_id: null,
	work_order_instance_space: null,
	work_order_text_fields: [],
	work_order_classification_field: null,
	work_order_lookup_fields: [],
	work_orders_query: "{ items { externalId } }",
	path_to_asset_class_work_orders: null,
	work_orders_filter: "status: OPEN",
	last_updated: null,
};

describe("WorkOrdersQuerySection", () => {
	it("renders the query textarea with the current config value", () => {
		render(
			<WorkOrdersQuerySection config={baseConfig} updateConfig={vi.fn()} />
		);
		expect(
			screen.getByDisplayValue("{ items { externalId } }")
		).toBeInTheDocument();
	});

	it("renders the filter textarea with the current config value", () => {
		render(
			<WorkOrdersQuerySection config={baseConfig} updateConfig={vi.fn()} />
		);
		expect(screen.getByDisplayValue("status: OPEN")).toBeInTheDocument();
	});

	it("calls updateConfig with 'work_orders_query' when the query textarea changes", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersQuerySection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("{ items { externalId } }"), {
			target: { value: "{ items { name } }" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"work_orders_query",
			"{ items { name } }"
		);
	});

	it("calls updateConfig with 'work_orders_filter' when the filter textarea changes", () => {
		const updateConfig = vi.fn();
		render(
			<WorkOrdersQuerySection config={baseConfig} updateConfig={updateConfig} />
		);
		fireEvent.change(screen.getByDisplayValue("status: OPEN"), {
			target: { value: "priority: HIGH" },
		});
		expect(updateConfig).toHaveBeenCalledWith(
			"work_orders_filter",
			"priority: HIGH"
		);
	});

	it("renders the collapsible query & filter hint section", () => {
		render(
			<WorkOrdersQuerySection config={baseConfig} updateConfig={vi.fn()} />
		);
		expect(
			screen.getByRole("button", { name: /query & filter hint/i })
		).toBeInTheDocument();
	});

	it("renders placeholder text when query and filter are null", () => {
		const emptyConfig = {
			...baseConfig,
			work_orders_query: null,
			work_orders_filter: null,
		};
		render(
			<WorkOrdersQuerySection config={emptyConfig} updateConfig={vi.fn()} />
		);
		const textareas = screen.getAllByRole("textbox");
		expect(textareas[0]).toHaveValue("");
		expect(textareas[1]).toHaveValue("");
	});
});
