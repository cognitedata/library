/**
 * Tests for ClassifierPage – mocks all hooks and child components.
 */

import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
	ClassificationResult,
	RawAgentResponse,
	WorkOrder,
} from "../types";

// ---- Hook mocks (must be declared before vi.mock calls) ----

const mockClassify = vi.fn();
const mockWriteBackClassification = vi.fn();
const mockClearResults = vi.fn();
const mockSetWorkOrderText = vi.fn();
const mockSetSelectedAssetClass = vi.fn();

const classificationDefaults = {
	workOrderText: "",
	setWorkOrderText: mockSetWorkOrderText,
	selectedAssetClass: "Unknown",
	setSelectedAssetClass: mockSetSelectedAssetClass,
	classificationResults: null as ClassificationResult | null,
	rawAgentResponse: null as RawAgentResponse | null,
	classifiedText: "",
	isClassifying: false,
	classifyError: null as string | null,
	canClassifyManual: false,
	isConnected: true,
	classify: mockClassify,
	clearResults: mockClearResults,
	writeBackClassification: mockWriteBackClassification,
};

let classificationState = { ...classificationDefaults };

const mockFetchById = vi.fn();
const mockFetchRecent = vi.fn();
const mockSetSelectedWorkOrder = vi.fn();
const mockSetRecentLimit = vi.fn();
const mockSetRecentAssetClasses = vi.fn();
const mockSetWorkOrderIdLookup = vi.fn();

const fetchDefaults = {
	selectedWorkOrder: null as WorkOrder | null,
	setSelectedWorkOrder: mockSetSelectedWorkOrder,
	recentWorkOrders: [] as WorkOrder[],
	recentLimit: 100,
	setRecentLimit: mockSetRecentLimit,
	recentAssetClasses: [] as string[],
	setRecentAssetClasses: mockSetRecentAssetClasses,
	workOrderIdLookup: "",
	setWorkOrderIdLookup: mockSetWorkOrderIdLookup,
	isFetching: false,
	fetchError: null as string | null,
	fetchById: mockFetchById,
	fetchRecent: mockFetchRecent,
};

let fetchState = { ...fetchDefaults };

const mockAddResultToEvalSet = vi.fn();
const mockDownloadEvalYaml = vi.fn();

const evalDefaults = {
	evalSetSize: null as number | null,
	alreadyInEvalSet: vi.fn().mockReturnValue(false),
	addResultToEvalSet: mockAddResultToEvalSet,
	downloadEvalYaml: mockDownloadEvalYaml,
};

let evalState = { ...evalDefaults };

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
	setConfig: vi.fn(),
};

// ---- Mocks ----
// Page state comes from four hooks plus bootstrap status. Replacing them with providers would reimplement the page.

// Classification hook double so the page does not call the agent.
vi.mock("../hooks/useClassification", () => ({
	useClassification: () => classificationState,
}));

// Fetch hook double so the page does not query work orders.
vi.mock("../hooks/useWorkOrderFetch", () => ({
	useWorkOrderFetch: () => fetchState,
}));

// Eval-set hook double so the page does not read CDF files.
vi.mock("../hooks/useEvalSet", () => ({
	useEvalSet: () => evalState,
}));

// Config hook double so the test does not load saved config.
vi.mock("../hooks/useConfig", () => ({
	useConfig: () => configDefaults,
}));

const mockRetry = vi.fn();
let mockBootstrapStatus = {
	status: "exists" as string,
	message: "Agent already exists in CDF.",
	timestamp: null as Date | null,
	agentExternalId: "test-project_work_order_classifier_helper_agent" as
		| string
		| null,
	retryToken: 0,
	retry: mockRetry,
	update: vi.fn(),
};

// Bootstrap context double so the test does not start the agent.
vi.mock("../contexts/AgentBootstrapContext", () => ({
	useAgentBootstrapStatus: () => mockBootstrapStatus,
}));

// Aura alerts and labels; no in-app provider replaces the design-system package.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({ children, ...props }: React.HTMLAttributes<HTMLDivElement>) => (
		<div role="alert" {...props}>
			{children}
		</div>
	),
	AlertDescription: ({ children }: { children?: React.ReactNode }) => (
		<span>{children}</span>
	),
	AlertTitle: ({ children }: { children?: React.ReactNode }) => (
		<strong>{children}</strong>
	),
	Label: ({
		children,
		...props
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label {...props} htmlFor={props.htmlFor ?? "field"}>
			{children}
		</label>
	),
}));

// App UI barrel wraps Radix; these stubs keep selects and buttons as plain DOM.
vi.mock("@/components/ui", () => ({
	buttonVariants: ({ variant, size }: { variant?: string; size?: string }) =>
		`btn-${variant ?? "default"} btn-size-${size ?? "default"}`,
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	ButtonGroup: ({
		children,
		...props
	}: React.HTMLAttributes<HTMLDivElement>) => <div {...props}>{children}</div>,
	Loader: () => <span data-testid="loader" />,
	AlertButton: ({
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
	Select: ({
		children,
		value,
	}: {
		children?: React.ReactNode;
		value?: string;
	}) => (
		<div data-testid="select" data-value={value}>
			{children}
		</div>
	),
	SelectContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	SelectItem: ({
		children,
		value,
	}: {
		children?: React.ReactNode;
		value?: string;
	}) => <option value={value}>{children}</option>,
	SelectTrigger: ({
		children,
		...props
	}: React.HTMLAttributes<HTMLDivElement>) => <div {...props}>{children}</div>,
	SelectValue: () => <span data-testid="select-value" />,
	DropdownMenu: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuCheckboxItem: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuTrigger: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
}));

// Virtualizer measures layout; stub a fixed row size so jsdom can render the table.
vi.mock("@tanstack/react-virtual", () => ({
	useVirtualizer: ({ count }: { count: number }) => ({
		getVirtualItems: () =>
			Array.from({ length: count }, (_, i) => ({
				index: i,
				key: String(i),
				start: i * 60,
				end: (i + 1) * 60,
				size: 60,
			})),
		getTotalSize: () => count * 60,
	}),
}));

// Child panels are fixtures so this file tests page wiring, not each panel.
vi.mock("../components", () => ({
	BentoCell: ({ children }: { children?: React.ReactNode }) => (
		<div data-testid="bento-cell">{children}</div>
	),
	BentoGrid: ({ children }: { children?: React.ReactNode }) => (
		<div data-testid="bento-grid">{children}</div>
	),
	DataCard: ({
		children,
		title,
		badge,
		variant,
		action,
	}: {
		children?: React.ReactNode;
		title?: string;
		badge?: string;
		variant?: string;
		action?: React.ReactNode;
	}) => (
		<div
			data-testid="data-card"
			data-title={title}
			data-badge={badge}
			data-variant={variant}
		>
			<h3>{title}</h3>
			{action && <div data-testid="data-card-action">{action}</div>}
			{children}
		</div>
	),
	EmptyState: ({
		title,
		description,
	}: {
		title?: string;
		description?: string;
	}) => (
		<div data-testid="empty-state">
			<span>{title}</span>
			{description && <span>{description}</span>}
		</div>
	),
	ResultsPanel: ({
		selectedWorkOrder,
	}: {
		selectedWorkOrder: WorkOrder | null;
	}) => (
		<div
			data-testid="results-panel"
			data-selected={selectedWorkOrder?.externalId ?? ""}
		>
			Results Panel
		</div>
	),
	SelectedWorkOrderDetails: ({
		workOrder,
		onClassify,
		onClear,
	}: {
		workOrder: WorkOrder;
		onClassify?: () => void;
		onClear?: () => void;
	}) => (
		<div data-testid="selected-work-order-details">
			<span>{workOrder.name}</span>
			<button type="button" onClick={onClassify}>
				Classify Selected
			</button>
			<button type="button" onClick={onClear}>
				Clear
			</button>
		</div>
	),
	WorkOrderRow: ({
		workOrder,
		onClassify,
	}: {
		workOrder: WorkOrder;
		onClassify?: () => void;
	}) => (
		<tr data-testid="work-order-row">
			<td>{workOrder.name}</td>
			<td>
				<button type="button" onClick={onClassify}>
					Classify
				</button>
			</td>
		</tr>
	),
	WorkOrderTableHeader: () => (
		<tr data-testid="work-order-table-header">
			<th>Header</th>
		</tr>
	),
}));

// Text extraction is a pure helper; the page tests pass a fixed string through.
vi.mock("../utils/workOrder", () => ({
	getWorkOrderText: (wo: WorkOrder) => wo.text ?? wo.name ?? "",
	getAssetClassForClassification: (wo: WorkOrder) =>
		wo.asset_class ?? "Unknown",
}));

// ---- Import component under test (after mocks) ----

import { ClassifierPage } from "./ClassifierPage";

// ---- Tests ----

describe("ClassifierPage", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		classificationState = { ...classificationDefaults };
		fetchState = { ...fetchDefaults };
		evalState = { ...evalDefaults };
		configDefaults.config.work_order_instance_space = "wo-space";
		mockBootstrapStatus = {
			status: "exists",
			message: "Agent already exists in CDF.",
			timestamp: null,
			agentExternalId: "test-agent",
			retryToken: 0,
			retry: mockRetry,
			update: vi.fn(),
		};
	});

	it("renders manual input method by default (textarea visible)", () => {
		render(<ClassifierPage />);
		expect(screen.getByLabelText("Work order text input")).toBeInTheDocument();
		expect(screen.getByRole("button", { name: /enter text/i })).toHaveAttribute(
			"aria-pressed",
			"true"
		);
	});

	it('switching to "lookup" shows the ID input', () => {
		render(<ClassifierPage />);
		const lookupBtn = screen.getByRole("button", { name: /lookup by id/i });
		fireEvent.click(lookupBtn);
		expect(
			screen.getByLabelText("Work order ID for lookup")
		).toBeInTheDocument();
		expect(
			screen.queryByLabelText("Work order text input")
		).not.toBeInTheDocument();
	});

	it('switching to "recent" shows the Fetch Recent button', () => {
		render(<ClassifierPage />);
		const recentBtn = screen.getByRole("button", { name: /^recent$/i });
		fireEvent.click(recentBtn);
		expect(
			screen.getByRole("button", { name: /fetch recent/i })
		).toBeInTheDocument();
		expect(
			screen.queryByLabelText("Work order text input")
		).not.toBeInTheDocument();
	});

	it("manual classify button disabled when text is empty", () => {
		classificationState.canClassifyManual = false;
		classificationState.workOrderText = "";
		render(<ClassifierPage />);
		const btn = screen.getByRole("button", {
			name: "Classify",
		});
		expect(btn).toBeDisabled();
	});

	it("manual classify button enabled when text is provided and canClassifyManual is true", () => {
		classificationState.canClassifyManual = true;
		classificationState.workOrderText = "Some work order text";
		render(<ClassifierPage />);
		const btn = screen.getByRole("button", {
			name: "Classify",
		});
		expect(btn).not.toBeDisabled();
	});

	it("classify keyboard shortcut (Ctrl+Enter) triggers classify", () => {
		classificationState.canClassifyManual = true;
		classificationState.workOrderText = "Test text";
		render(<ClassifierPage />);
		const textarea = screen.getByLabelText("Work order text input");
		fireEvent.keyDown(textarea, { key: "Enter", ctrlKey: true });
		expect(mockClassify).toHaveBeenCalledWith("Test text", "Unknown");
	});

	it("shows classification results when classificationResults is set", () => {
		classificationState.classificationResults = {
			failure_mode_name: "Bearing Failure",
			reasoning: "Because bearings",
		};
		render(<ClassifierPage />);
		expect(screen.getByTestId("results-panel")).toBeInTheDocument();
		expect(screen.queryByText("No results yet")).not.toBeInTheDocument();
	});

	it("shows empty state when no results", () => {
		classificationState.classificationResults = null;
		render(<ClassifierPage />);
		expect(screen.getByText("No results yet")).toBeInTheDocument();
	});

	it("shows error alert when classifyError is set", () => {
		classificationState.classifyError = "Something went wrong";
		render(<ClassifierPage />);
		const alerts = screen.getAllByRole("alert");
		const errorAlert = alerts.find((el) =>
			el.textContent?.includes("Something went wrong")
		);
		expect(errorAlert).toBeTruthy();
	});

	it("shows fetch error alert in recent mode", () => {
		fetchState.fetchError = "Network error";
		render(<ClassifierPage />);
		const recentBtn = screen.getByRole("button", { name: /^recent$/i });
		fireEvent.click(recentBtn);
		const alerts = screen.getAllByRole("alert");
		const errorAlert = alerts.find((el) =>
			el.textContent?.includes("Network error")
		);
		expect(errorAlert).toBeTruthy();
	});

	it("shows recent work orders table when available", () => {
		fetchState.recentWorkOrders = [
			{
				externalId: "wo-1",
				name: "WO 1",
				text: "Fix pump",
				asset_class: "Pump",
			},
			{
				externalId: "wo-2",
				name: "WO 2",
				text: "Check motor",
				asset_class: "Motor",
			},
		];
		render(<ClassifierPage />);
		const recentBtn = screen.getByRole("button", { name: /^recent$/i });
		fireEvent.click(recentBtn);
		expect(screen.getByLabelText("Recent work orders")).toBeInTheDocument();
		expect(screen.getAllByTestId("work-order-row")).toHaveLength(2);
	});

	it("classifyWithWorkOrder is invoked when a work order row classify button is clicked", () => {
		fetchState.recentWorkOrders = [
			{
				externalId: "wo-1",
				name: "WO 1",
				text: "Fix pump",
				asset_class: "Pump",
			},
		];
		render(<ClassifierPage />);
		fireEvent.click(screen.getByRole("button", { name: /^recent$/i }));
		fireEvent.click(screen.getByRole("button", { name: "Classify" }));
		expect(mockClassify).toHaveBeenCalled();
	});

	it("classifySelected is invoked when SelectedWorkOrderDetails classify button is clicked", () => {
		fetchState.selectedWorkOrder = {
			externalId: "wo-1",
			name: "Test WO",
			text: "Some text",
			asset_class: "Pump",
		};
		render(<ClassifierPage />);
		fireEvent.click(screen.getByRole("button", { name: /lookup by id/i }));
		fireEvent.click(screen.getByRole("button", { name: "Classify Selected" }));
		expect(mockClassify).toHaveBeenCalled();
	});

	it("shows empty state after fetch with no results", () => {
		render(<ClassifierPage />);
		fireEvent.click(screen.getByRole("button", { name: /^recent$/i }));
		// Click Fetch Recent to set hasFetchedRecent=true
		fireEvent.click(screen.getByRole("button", { name: /fetch recent/i }));
		expect(screen.getByText("No work orders found")).toBeInTheDocument();
	});

	it("AgentStatusBanner shows checking state", () => {
		mockBootstrapStatus = { ...mockBootstrapStatus, status: "checking" };
		render(<ClassifierPage />);
		expect(screen.getByText(/Setting up AI agent/i)).toBeInTheDocument();
	});

	it("AgentStatusBanner shows error state with retry and dismiss buttons", () => {
		mockBootstrapStatus = { ...mockBootstrapStatus, status: "error" };
		render(<ClassifierPage />);
		expect(screen.getByText("AI agent unavailable")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /retry agent setup/i })
		).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /dismiss agent warning/i })
		).toBeInTheDocument();
	});

	it("AgentStatusBanner retry button calls retry", () => {
		mockBootstrapStatus = { ...mockBootstrapStatus, status: "error" };
		render(<ClassifierPage />);
		fireEvent.click(screen.getByRole("button", { name: /retry agent setup/i }));
		expect(mockRetry).toHaveBeenCalledOnce();
	});

	it("AgentStatusBanner dismiss button hides the banner", () => {
		mockBootstrapStatus = { ...mockBootstrapStatus, status: "error" };
		render(<ClassifierPage />);
		fireEvent.click(
			screen.getByRole("button", { name: /dismiss agent warning/i })
		);
		expect(screen.queryByText("AI agent unavailable")).not.toBeInTheDocument();
	});

	it("AgentStatusBanner returns null when status is idle", () => {
		mockBootstrapStatus = { ...mockBootstrapStatus, status: "idle" };
		render(<ClassifierPage />);
		expect(screen.queryByText(/Setting up AI agent/i)).not.toBeInTheDocument();
		expect(screen.queryByText("AI agent unavailable")).not.toBeInTheDocument();
	});

	it("shows asset class warning when selectedAssetClass is Unknown", () => {
		classificationState.selectedAssetClass = "Unknown";
		render(<ClassifierPage />);
		expect(
			screen.getByText(/Classification will use generic failure modes/i)
		).toBeInTheDocument();
	});

	describe("classification state binding", () => {
		const lookedUp: WorkOrder = {
			externalId: "wo-1",
			name: "Looked up WO",
			text: "Some text",
			asset_class: "Pump",
		};

		it("does not hand a looked-up work order to the results in Enter text mode", () => {
			fetchState.selectedWorkOrder = lookedUp;
			classificationState.classificationResults = {
				failure_mode_external_id: "fm1",
				failure_mode_name: "Bearing Failure",
			};
			render(<ClassifierPage />);
			expect(screen.getByTestId("results-panel")).toHaveAttribute(
				"data-selected",
				""
			);

			fireEvent.click(screen.getByRole("button", { name: /lookup by id/i }));
			expect(screen.getByTestId("results-panel")).toHaveAttribute(
				"data-selected",
				"wo-1"
			);
		});

		it("clears the selected work order when switching to Enter text", () => {
			fetchState.selectedWorkOrder = lookedUp;
			render(<ClassifierPage />);
			fireEvent.click(screen.getByRole("button", { name: /lookup by id/i }));
			expect(mockSetSelectedWorkOrder).not.toHaveBeenCalled();

			fireEvent.click(screen.getByRole("button", { name: /enter text/i }));

			expect(mockSetSelectedWorkOrder).toHaveBeenCalledWith(null);
		});

		it("clears the selected work order when classifying manual text", () => {
			classificationState.canClassifyManual = true;
			classificationState.workOrderText = "Manual text";
			fetchState.selectedWorkOrder = lookedUp;
			render(<ClassifierPage />);

			fireEvent.click(screen.getByRole("button", { name: "Classify" }));

			expect(mockSetSelectedWorkOrder).toHaveBeenCalledWith(null);
			expect(mockClassify).toHaveBeenCalledWith("Manual text", "Unknown");
		});

		it("clears the previous classification when fetching another work order by ID", () => {
			fetchState.workOrderIdLookup = "WO-2";
			render(<ClassifierPage />);
			fireEvent.click(screen.getByRole("button", { name: /lookup by id/i }));

			fireEvent.click(screen.getByRole("button", { name: "Fetch" }));

			expect(mockClearResults).toHaveBeenCalledOnce();
			expect(mockFetchById).toHaveBeenCalledOnce();
		});

		it("clears the previous classification when fetching recent work orders", () => {
			render(<ClassifierPage />);
			fireEvent.click(screen.getByRole("button", { name: /^recent$/i }));

			fireEvent.click(screen.getByRole("button", { name: /fetch recent/i }));

			expect(mockClearResults).toHaveBeenCalledOnce();
			expect(mockFetchRecent).toHaveBeenCalledOnce();
		});

		it("disables fetching when the work order instance space is only whitespace", () => {
			configDefaults.config.work_order_instance_space = "   ";
			render(<ClassifierPage />);
			fireEvent.click(screen.getByRole("button", { name: /^recent$/i }));
			expect(
				screen.getByRole("button", { name: /fetch recent/i })
			).toBeDisabled();

			fireEvent.click(screen.getByRole("button", { name: /lookup by id/i }));
			expect(screen.getByRole("button", { name: "Fetch" })).toBeDisabled();
		});
	});

	it("Fetch Recent button triggers fetchRecent and sets hasFetchedRecent", () => {
		render(<ClassifierPage />);
		fireEvent.click(screen.getByRole("button", { name: /^recent$/i }));
		fireEvent.click(screen.getByRole("button", { name: /fetch recent/i }));
		expect(mockFetchRecent).toHaveBeenCalledOnce();
	});
});
