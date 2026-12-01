import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import React, { createRef } from "react";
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
	>(({ value, onChange, ...props }, ref) => (
		<input ref={ref} value={value} onChange={onChange} {...props} />
	)),
	Separator: () => <hr />,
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
		<div role="alert" data-variant={variant} {...props}>
			{children}
		</div>
	),
	AlertDescription: ({ children }: { children?: React.ReactNode }) => (
		<span>{children}</span>
	),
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
import { GeneralSection } from "./GeneralSection";

const baseConfig: ConfigData = {
	asset_classes: [],
	failure_modes: [],
	header_color: null,
	logo_url: null,
	header_text_color: null,
	model_space: "my-space",
	model_external_id: "MyModel",
	model_version: "v1",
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
};

function makeProps(overrides?: Partial<typeof baseConfig>) {
	return {
		config: { ...baseConfig, ...overrides },
		updateConfig: vi.fn(),
		cdfSyncStatus: "idle" as const,
		cdfSyncMessage: "",
		onSyncToCdf: vi.fn(),
		onLoadFromCdf: vi.fn(),
		onRequestReset: vi.fn(),
		onImportFile: vi.fn(),
		onExportConfig: vi.fn(),
		fileInputRef: createRef<HTMLInputElement | null>(),
	};
}

describe("GeneralSection", () => {
	it("renders model space, model ID, and model version inputs with current config values", () => {
		render(<GeneralSection {...makeProps()} />);
		expect(screen.getByDisplayValue("my-space")).toBeInTheDocument();
		expect(screen.getByDisplayValue("MyModel")).toBeInTheDocument();
		expect(screen.getByDisplayValue("v1")).toBeInTheDocument();
	});

	it("calls updateConfig with 'model_space' when the model space input changes", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.change(screen.getByDisplayValue("my-space"), {
			target: { value: "new-space" },
		});
		expect(props.updateConfig).toHaveBeenCalledWith("model_space", "new-space");
	});

	it("calls updateConfig with 'model_external_id' when the model ID input changes", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.change(screen.getByDisplayValue("MyModel"), {
			target: { value: "NewModel" },
		});
		expect(props.updateConfig).toHaveBeenCalledWith(
			"model_external_id",
			"NewModel"
		);
	});

	it("calls updateConfig with 'model_version' when the model version input changes", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.change(screen.getByDisplayValue("v1"), {
			target: { value: "v2" },
		});
		expect(props.updateConfig).toHaveBeenCalledWith("model_version", "v2");
	});

	it("calls onSyncToCdf when 'Save to Cognite' button is clicked", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.click(
			screen.getByRole("button", { name: /save configuration to cognite/i })
		);
		expect(props.onSyncToCdf).toHaveBeenCalledOnce();
	});

	it("calls onLoadFromCdf when 'Load from Cognite' button is clicked", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.click(
			screen.getByRole("button", { name: /load shared configuration/i })
		);
		expect(props.onLoadFromCdf).toHaveBeenCalledOnce();
	});

	it("calls onExportConfig when 'Export config' button is clicked", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		const exportButton = screen.getByText("Export config").closest("button");
		if (!exportButton) throw new Error("Export config button not found");
		fireEvent.click(exportButton);
		expect(props.onExportConfig).toHaveBeenCalledOnce();
	});

	it("calls onRequestReset when 'Reset to defaults' button is clicked", () => {
		const props = makeProps();
		render(<GeneralSection {...props} />);
		fireEvent.click(
			screen.getByRole("button", { name: /reset configuration to defaults/i })
		);
		expect(props.onRequestReset).toHaveBeenCalledOnce();
	});

	it("disables sync buttons while cdfSyncStatus is 'loading'", () => {
		render(
			<GeneralSection
				{...makeProps()}
				cdfSyncStatus="loading"
				cdfSyncMessage="Syncing..."
			/>
		);
		expect(
			screen.getByRole("button", { name: /save configuration to cognite/i })
		).toBeDisabled();
		expect(
			screen.getByRole("button", { name: /load shared configuration/i })
		).toBeDisabled();
	});

	it("shows success alert when cdfSyncStatus is 'success'", () => {
		render(
			<GeneralSection
				{...makeProps()}
				cdfSyncStatus="success"
				cdfSyncMessage="Saved!"
			/>
		);
		expect(screen.getByRole("alert")).toBeInTheDocument();
		expect(screen.getByText("Saved!")).toBeInTheDocument();
	});

	it("shows error alert when cdfSyncStatus is 'error'", () => {
		render(
			<GeneralSection
				{...makeProps()}
				cdfSyncStatus="error"
				cdfSyncMessage="Failed."
			/>
		);
		const alert = screen.getByRole("alert");
		expect(alert).toBeInTheDocument();
		expect(alert).toHaveAttribute("data-variant", "error");
		expect(screen.getByText("Failed.")).toBeInTheDocument();
	});

	it("does not show alert when cdfSyncStatus is 'idle'", () => {
		render(
			<GeneralSection {...makeProps()} cdfSyncStatus="idle" cdfSyncMessage="" />
		);
		expect(screen.queryByRole("alert")).not.toBeInTheDocument();
	});
});
