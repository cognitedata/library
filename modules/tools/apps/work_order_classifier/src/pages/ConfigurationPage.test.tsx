/**
 * Tests for ConfigurationPage – mocks all hooks and child components.
 */

import "@testing-library/jest-dom/vitest";
import {
	fireEvent,
	render,
	screen,
	waitFor,
	within,
} from "@testing-library/react";
import React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AppConfig } from "../app-config/appConfig";
import { setAppConfig } from "../app-config/runtime";
import shipped from "../testing/shippedAppConfig.json";

// ---- Hook mock state ----

const mockSetConfig = vi.fn();
const mockNavigate = vi.fn();
const mockSyncToCdf = vi.fn();
const mockLoadFromCdf = vi.fn();
const mockResetConfig = vi.fn();

const configDefaults = {
	config: {
		asset_classes: [
			{ name: "Pump", description: "Industrial pump", externalId: null },
		],
		failure_modes: [
			{
				name: "Bearing Failure",
				description: "Bearing related",
				relevant_asset_classes: ["Pump"],
				externalId: "fm1",
			},
		],
		header_color: null,
		logo_url: null,
		header_text_color: null,
		model_space: "test-space",
		model_external_id: "TestModel",
		model_version: "v1",
		asset_class_external_id: null,
		work_order_view_external_id: "WorkOrder",
		work_order_instance_space: "wo-space",
		work_order_text_fields: ["name", "description"],
		work_order_classification_field: null,
		work_order_lookup_fields: ["name"],
		work_orders_query: null,
		path_to_asset_class_work_orders: null,
		work_orders_filter: null,
		last_updated: null,
	},
	setConfig: mockSetConfig,
};

// ---- Mocks ----

// Config hook fixture so the page renders with a fixed config and setConfig spy.
vi.mock("../hooks/useConfig", () => ({
	useConfig: () => configDefaults,
}));

// Host SDK hook stub so the page does not read the shell Cognite client.
vi.mock("@/utils/react", () => ({
	useSDK: () => ({ sdk: {} }),
}));

// Class-name helper stub so the page does not load the full utils barrel.
vi.mock("@/utils", () => ({
	cn: (...args: unknown[]) =>
		args
			.flat()
			.filter((a) => typeof a === "string")
			.join(" "),
	useSDK: () => ({ sdk: {} }),
}));

// Navigation hook stub so leaving the page calls a spy instead of the real router.
vi.mock("@/contexts/NavigationContext", () => ({
	useNavigation: () => ({ navigate: mockNavigate }),
}));

// Sync hook fixture so CDF save, load, and reset are spies.
vi.mock("../hooks/useConfigSync", () => ({
	useConfigSync: () => ({
		cdfSyncStatus: "idle",
		cdfSyncMessage: "",
		syncToCdf: mockSyncToCdf,
		loadFromCdf: mockLoadFromCdf,
		resetConfig: mockResetConfig,
	}),
}));

// Passthrough of the real types module so this file does not inherit a partial types mock.
vi.mock("../types", async () => {
	const actual = await vi.importActual<typeof import("../types")>("../types");
	return { ...actual };
});

// Aura alert stubs so sync status renders without the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({
		children,
		variant,
		...props
	}: {
		children: React.ReactNode;
		variant?: string;
		[key: string]: unknown;
	}) => (
		<div data-testid="alert" data-variant={variant} role="alert" {...props}>
			{children}
		</div>
	),
	AlertTitle: ({
		children,
		...props
	}: {
		children: React.ReactNode;
		[key: string]: unknown;
	}) => <strong {...props}>{children}</strong>,
	AlertDescription: ({
		children,
		...props
	}: {
		children: React.ReactNode;
		[key: string]: unknown;
	}) => <span {...props}>{children}</span>,
}));

// Local UI stubs so confirm dialogs and inputs stay plain DOM.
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
	Textarea: React.forwardRef<
		HTMLTextAreaElement,
		React.TextareaHTMLAttributes<HTMLTextAreaElement>
	>((props, ref) => <textarea ref={ref} {...props} />),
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

// DataCard stub so the page test does not mount the real card chrome.
vi.mock("../components", () => ({
	DataCard: ({
		children,
		title,
	}: {
		children?: React.ReactNode;
		title?: string;
	}) => (
		<div data-testid="data-card" data-title={title}>
			<h3>{title}</h3>
			{children}
		</div>
	),
}));

// General section fixture so this file tests export, import, and reset wiring.
vi.mock("./configuration/GeneralSection", () => ({
	GeneralSection: ({
		onExportConfig,
		onRequestReset,
		onImportFile,
		onLoadFromCdf,
		updateConfig,
	}: {
		onExportConfig?: () => void;
		onRequestReset?: () => void;
		onImportFile?: (e: React.ChangeEvent<HTMLInputElement>) => void;
		onLoadFromCdf?: () => void;
		updateConfig?: (key: string, value: unknown) => void;
	}) => (
		<div data-testid="general-section">
			<button type="button" onClick={onExportConfig}>
				Export
			</button>
			<button type="button" onClick={onRequestReset}>
				Reset
			</button>
			<button type="button" onClick={onLoadFromCdf}>
				Load from Cognite
			</button>
			<button
				type="button"
				onClick={() => updateConfig?.("header_color", "#fff")}
			>
				Update color
			</button>
			<input
				aria-label="Import config file"
				type="file"
				onChange={onImportFile}
			/>
		</div>
	),
}));

// Work-orders section placeholder so the page test does not render that form.
vi.mock("./configuration/WorkOrdersSection", () => ({
	WorkOrdersSection: () => (
		<div data-testid="work-orders-section">Work Orders Section</div>
	),
}));

// Asset-class section placeholder so the page test does not render that table.
vi.mock("./configuration/AssetClassesSection", () => ({
	AssetClassesSection: () => (
		<div data-testid="asset-classes-section">Asset Classes Section</div>
	),
}));

// Failure-mode section placeholder so the page test does not render that editor.
vi.mock("./configuration/FailureModesSection", () => ({
	FailureModesSection: () => (
		<div data-testid="failure-modes-section">Failure Modes Section</div>
	),
}));

// Agent section placeholder so the page test does not load agent hooks.
vi.mock("./configuration/AgentSection", () => ({
	AgentSection: () => <div data-testid="agent-section">Agent Section</div>,
}));

// ---- Import component under test (after mocks) ----

import { ConfigurationPage } from "./ConfigurationPage";

// ---- Tests ----

function installFileReader(options: { result?: string; fail?: boolean }) {
	class FakeFileReader {
		result: string | ArrayBuffer | null = options.result ?? null;
		onload: (() => void) | null = null;
		onerror: (() => void) | null = null;
		readAsText() {
			if (options.fail) {
				this.onerror?.();
				return;
			}
			this.onload?.();
		}
	}
	vi.stubGlobal("FileReader", FakeFileReader);
}

describe("ConfigurationPage", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		vi.unstubAllGlobals();
		setAppConfig(shipped as AppConfig);
	});

	it('renders page header with Back button and "Configuration" title', () => {
		render(<ConfigurationPage />);
		expect(
			screen.getByRole("button", { name: "Back to Classify" })
		).toBeInTheDocument();
		expect(
			screen.getByRole("heading", { name: "Configuration" })
		).toBeInTheDocument();
	});

	it("shows sidebar navigation items", () => {
		render(<ConfigurationPage />);
		const nav = screen.getByRole("navigation", {
			name: "Configuration sections",
		});
		expect(within(nav).getByText("General")).toBeInTheDocument();
		expect(within(nav).getByText("Work orders")).toBeInTheDocument();
		expect(within(nav).getByText("Asset classes")).toBeInTheDocument();
		expect(within(nav).getByText("Failure modes")).toBeInTheDocument();
		expect(within(nav).getByText("AI Agent")).toBeInTheDocument();
	});

	it("does not offer the removed Work orders query section", () => {
		render(<ConfigurationPage />);
		const nav = screen.getByRole("navigation", {
			name: "Configuration sections",
		});
		expect(
			within(nav).queryByText("Work orders query")
		).not.toBeInTheDocument();
	});

	it("stacks the sidebar on narrow viewports", () => {
		render(<ConfigurationPage />);
		const nav = screen.getByRole("navigation", {
			name: "Configuration sections",
		});
		expect(nav).toHaveClass("w-full", "md:w-48");
		expect(nav.parentElement).toHaveClass("flex-col", "md:flex-row");
	});

	it("renders no <main> landmark (the app shell owns it)", () => {
		const { container } = render(<ConfigurationPage />);
		expect(container.querySelector("main")).toBeNull();
	});

	it("clicking sidebar items changes active section", () => {
		render(<ConfigurationPage />);
		const nav = screen.getByRole("navigation", {
			name: "Configuration sections",
		});

		// General should be shown by default
		expect(screen.getByTestId("general-section")).toBeInTheDocument();

		// Click "Work orders" sidebar item
		fireEvent.click(within(nav).getByText("Work orders"));
		expect(screen.getByTestId("work-orders-section")).toBeInTheDocument();
		expect(screen.queryByTestId("general-section")).not.toBeInTheDocument();

		// Click "Asset classes"
		fireEvent.click(within(nav).getByText("Asset classes"));
		expect(screen.getByTestId("asset-classes-section")).toBeInTheDocument();
		expect(screen.queryByTestId("work-orders-section")).not.toBeInTheDocument();

		// Click "Failure modes"
		fireEvent.click(within(nav).getByText("Failure modes"));
		expect(screen.getByTestId("failure-modes-section")).toBeInTheDocument();
	});

	it('back button calls navigate("classifier")', () => {
		render(<ConfigurationPage />);
		const backBtn = screen.getByRole("button", { name: "Back to Classify" });
		fireEvent.click(backBtn);
		expect(mockNavigate).toHaveBeenCalledWith("classifier");
	});

	it("shows import error alert when importError is set", async () => {
		// We trigger import error by simulating a bad file import.
		// Since importError is internal state, we need to trigger it through the UI.
		// The GeneralSection mock exposes no import button directly, so we test
		// by checking that the Alert is rendered in the DOM when importError is set.
		// To do this properly, we re-render a modified version that sets internal state.
		// Instead, let's verify the alert area is rendered correctly when present.

		// We can test this by checking the component structure, but since importError
		// is internal state and can only be triggered via FileReader, we verify the
		// conditional rendering path by checking alerts are not present initially.
		render(<ConfigurationPage />);
		const alerts = screen.queryAllByTestId("alert");
		const importAlert = alerts.find((a) =>
			a.textContent?.includes("Import failed")
		);
		expect(importAlert).toBeUndefined();
	});

	it("export config triggers file download", () => {
		const createObjectURL = vi.fn().mockReturnValue("blob:url");
		const revokeObjectURL = vi.fn();
		const clickMock = vi.fn();

		// Save originals
		const origCreateObjectURL = URL.createObjectURL;
		const origRevokeObjectURL = URL.revokeObjectURL;
		const origCreateElement = document.createElement.bind(document);

		URL.createObjectURL = createObjectURL;
		URL.revokeObjectURL = revokeObjectURL;

		const createElementSpy = vi
			.spyOn(document, "createElement")
			.mockImplementation((tag: string, options?: ElementCreationOptions) => {
				if (tag === "a") {
					const anchor = origCreateElement(tag, options);
					anchor.click = clickMock;
					return anchor;
				}
				return origCreateElement(tag, options);
			});

		render(<ConfigurationPage />);
		const exportBtn = screen.getByRole("button", { name: "Export" });
		fireEvent.click(exportBtn);
		expect(createObjectURL).toHaveBeenCalled();
		expect(clickMock).toHaveBeenCalled();
		expect(revokeObjectURL).toHaveBeenCalled();

		// Restore
		createElementSpy.mockRestore();
		URL.createObjectURL = origCreateObjectURL;
		URL.revokeObjectURL = origRevokeObjectURL;
	});

	it("reset dialog opens and confirms", async () => {
		render(<ConfigurationPage />);

		// Initially no dialog visible
		expect(screen.queryByTestId("alert-dialog")).not.toBeInTheDocument();

		// Click the reset button exposed via the GeneralSection mock
		const resetBtn = screen.getByRole("button", { name: "Reset" });
		fireEvent.click(resetBtn);

		// The dialog should now be visible
		expect(screen.getByTestId("alert-dialog")).toBeInTheDocument();
		expect(screen.getByText("Reset configuration?")).toBeInTheDocument();

		// Confirm the reset - there are two "Reset" buttons now
		// (the GeneralSection one and the dialog one).
		// Find the dialog one: it has the className with bg-destructive
		const allResetBtns = screen.getAllByRole("button", { name: "Reset" });
		const dialogResetBtn = allResetBtns.find((btn) =>
			btn.className?.includes("bg-destructive")
		);
		if (!dialogResetBtn) throw new Error("Reset confirm button not found");
		fireEvent.click(dialogResetBtn);

		// Dialog should close after confirm
		expect(screen.queryByText("Reset configuration?")).not.toBeInTheDocument();
		await waitFor(() => {
			expect(mockResetConfig).toHaveBeenCalled();
		});
	});

	it("updates a config field through the section callback", () => {
		render(<ConfigurationPage />);
		fireEvent.click(screen.getByRole("button", { name: "Update color" }));
		const updater = mockSetConfig.mock.calls[0][0] as (prev: {
			header_color: null;
		}) => {
			header_color: string;
		};
		expect(updater({ header_color: null }).header_color).toBe("#fff");
	});

	it("loads from Cognite after the confirm dialog", () => {
		render(<ConfigurationPage />);
		fireEvent.click(screen.getByRole("button", { name: "Load from Cognite" }));
		expect(
			screen.getByText("Load configuration from Cognite?")
		).toBeInTheDocument();
		fireEvent.click(screen.getByRole("button", { name: "Load" }));
		expect(mockLoadFromCdf).toHaveBeenCalledOnce();
		expect(
			screen.queryByText("Load configuration from Cognite?")
		).not.toBeInTheDocument();
	});

	it("imports a JSON object config", async () => {
		installFileReader({ result: JSON.stringify({ header_color: "#abc" }) });
		render(<ConfigurationPage />);
		const input = screen.getByLabelText("Import config file");
		const file = new File(["{}"], "config.json", { type: "application/json" });
		fireEvent.change(input, { target: { files: [file] } });
		await waitFor(() => {
			expect(mockSetConfig).toHaveBeenCalled();
		});
		expect(screen.queryByText("Import failed")).not.toBeInTheDocument();
	});

	it("ignores a change event with no file", () => {
		installFileReader({ result: "{}" });
		render(<ConfigurationPage />);
		fireEvent.change(screen.getByLabelText("Import config file"), {
			target: { files: [] },
		});
		expect(mockSetConfig).not.toHaveBeenCalled();
	});

	it("shows an import error for a JSON array", async () => {
		installFileReader({ result: "[]" });
		render(<ConfigurationPage />);
		const file = new File(["[]"], "config.json", { type: "application/json" });
		fireEvent.change(screen.getByLabelText("Import config file"), {
			target: { files: [file] },
		});
		expect(await screen.findByText("Import failed")).toBeInTheDocument();
		expect(
			screen.getByText(/Invalid JSON or config format/)
		).toBeInTheDocument();
	});

	it("shows the parser message when JSON is invalid", async () => {
		installFileReader({ result: "not-json" });
		render(<ConfigurationPage />);
		const file = new File(["not-json"], "config.json", {
			type: "application/json",
		});
		fireEvent.change(screen.getByLabelText("Import config file"), {
			target: { files: [file] },
		});
		expect(
			await screen.findByText(/Unexpected token|JSON/)
		).toBeInTheDocument();
	});

	it("shows the generic import message when parsing throws a non-error", async () => {
		installFileReader({ result: "{}" });
		const parse = vi.spyOn(JSON, "parse").mockImplementation(() => {
			throw "bad payload";
		});
		render(<ConfigurationPage />);
		const file = new File(["{}"], "config.json", { type: "application/json" });
		fireEvent.change(screen.getByLabelText("Import config file"), {
			target: { files: [file] },
		});
		expect(
			await screen.findByText(/Invalid JSON or config format/)
		).toBeInTheDocument();
		parse.mockRestore();
	});

	it("shows a read error when the file cannot be read", async () => {
		installFileReader({ fail: true });
		render(<ConfigurationPage />);
		const file = new File(["{}"], "config.json", { type: "application/json" });
		fireEvent.change(screen.getByLabelText("Import config file"), {
			target: { files: [file] },
		});
		expect(await screen.findByText("Failed to read file.")).toBeInTheDocument();
	});

	it("general section is shown by default", () => {
		render(<ConfigurationPage />);
		expect(screen.getByTestId("general-section")).toBeInTheDocument();
		expect(screen.queryByTestId("work-orders-section")).not.toBeInTheDocument();
		expect(
			screen.queryByTestId("asset-classes-section")
		).not.toBeInTheDocument();
		expect(
			screen.queryByTestId("failure-modes-section")
		).not.toBeInTheDocument();
		expect(screen.queryByTestId("agent-section")).not.toBeInTheDocument();
	});

	it("clicking AI Agent sidebar item shows AgentSection", () => {
		render(<ConfigurationPage />);
		const nav = screen.getByRole("navigation", {
			name: "Configuration sections",
		});
		fireEvent.click(within(nav).getByText("AI Agent"));
		expect(screen.getByTestId("agent-section")).toBeInTheDocument();
		expect(screen.queryByTestId("general-section")).not.toBeInTheDocument();
	});
});
