import type React from "react";
/**
 * Tests for ResultsPanel component.
 */

import "@testing-library/jest-dom/vitest";
import { act, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// ---- Mocks ----

// Aura alert primitives; ResultsPanel only checks variant and text.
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

// Collapsible and confirm-dialog stubs so the panel stays plain DOM.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Collapsible: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	CollapsibleTrigger: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	CollapsibleContent: ({
		children,
		...props
	}: React.HTMLAttributes<HTMLDivElement>) => <div {...props}>{children}</div>,
	Separator: () => <hr />,
	AlertDialog: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogTrigger: ({ children }: { children?: React.ReactNode }) => (
		<>{children}</>
	),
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

// Class-name helper stub so the panel does not load the full utils barrel.
vi.mock("@/utils", () => ({
	cn: (...args: unknown[]) =>
		args
			.flat()
			.filter((a) => typeof a === "string")
			.join(" "),
}));

// Pure lookup, not a service method. Stubbing it isolates the panel from failure-mode matching.
vi.mock("../lib/classifier", () => ({
	getFailureModeById: vi.fn(),
}));

import { getFailureModeById } from "../lib/classifier";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	WorkOrder,
} from "../types";
import { ResultsPanel } from "./ResultsPanel";

const mockedGetFailureModeById = vi.mocked(getFailureModeById);

// ---- Helpers ----

const baseFailureModes: FailureMode[] = [
	{
		name: "Bearing Failure",
		externalId: "fm-bearing",
		description: "Bearing related failure",
		relevant_asset_classes: ["Pump"],
	},
	{
		name: "Seal Leak",
		externalId: "fm-seal",
		description: "Seal leak",
		relevant_asset_classes: [],
	},
];

const baseConfig: ConfigData = {
	asset_classes: [],
	failure_modes: baseFailureModes,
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
};

const defaultProps = {
	failureModes: baseFailureModes,
	classifiedText: "Replace bearing on pump",
	selectedWorkOrder: null as WorkOrder | null,
	config: baseConfig,
	isConnected: false,
	evalSetSize: null,
	alreadyInEvalSet: false,
	onAddToEvalSet: vi.fn().mockResolvedValue({ success: true }),
	onDownloadEvalYaml: vi.fn().mockResolvedValue(undefined),
	onWriteBack: vi.fn().mockResolvedValue({ success: true }),
	rawResponse: null,
};

// ---- Tests ----

describe("ResultsPanel", () => {
	it("renders classified failure mode name", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "The work order describes a bearing issue.",
		};

		render(<ResultsPanel {...defaultProps} result={result} />);

		expect(screen.getByText("Bearing Failure")).toBeInTheDocument();
		expect(screen.getByText("Classified failure mode")).toBeInTheDocument();
	});

	it("renders reasoning/explanation", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Bearing replacement needed due to vibration.",
		};

		render(<ResultsPanel {...defaultProps} result={result} />);

		expect(screen.getByText("Explanation")).toBeInTheDocument();
		expect(
			screen.getByText("Bearing replacement needed due to vibration.")
		).toBeInTheDocument();
	});

	it("shows error alert when result.error is set", () => {
		mockedGetFailureModeById.mockReturnValue(null);
		const result: ClassificationResult = {
			error: "Unable to classify",
		};

		render(<ResultsPanel {...defaultProps} result={result} />);

		const alert = screen.getByRole("alert");
		expect(alert).toBeInTheDocument();
		expect(alert).toHaveAttribute("data-variant", "error");
	});

	it("shows custom error message", () => {
		mockedGetFailureModeById.mockReturnValue(null);
		const result: ClassificationResult = {
			error: "Something went wrong",
		};

		render(<ResultsPanel {...defaultProps} result={result} />);

		expect(screen.getByText("Something went wrong")).toBeInTheDocument();
	});

	it("shows eval set buttons when connected with selectedWorkOrder and failureModeId", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test reasoning",
		};
		const workOrder: WorkOrder = {
			externalId: "wo-1",
			name: "Test WO",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
			/>
		);

		expect(screen.getByText("Add to eval set")).toBeInTheDocument();
		expect(screen.getByText("Download eval set YAML")).toBeInTheDocument();
	});

	it("shows 'Added to eval set' when alreadyInEvalSet is true", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = {
			externalId: "wo-1",
			name: "Test WO",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				alreadyInEvalSet
			/>
		);

		expect(screen.getByText("Added to eval set")).toBeInTheDocument();
	});

	it("does not show eval set section when not connected", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test reasoning",
		};
		const workOrder: WorkOrder = {
			externalId: "wo-1",
			name: "Test WO",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected={false}
			/>
		);

		expect(screen.queryByText("Add to eval set")).not.toBeInTheDocument();
	});

	it("does not show eval set section when no selectedWorkOrder", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={null}
				isConnected
			/>
		);

		expect(screen.queryByText("Add to eval set")).not.toBeInTheDocument();
	});

	it("handleAddToEvalSet calls onAddToEvalSet and shows no error on success", async () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const onAddToEvalSet = vi.fn().mockResolvedValue({ success: true });
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };

		const { findByText } = render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				onAddToEvalSet={onAddToEvalSet}
			/>
		);

		const addBtn = await findByText("Add to eval set");
		addBtn.click();

		await waitFor(() =>
			expect(onAddToEvalSet).toHaveBeenCalledWith(
				workOrder,
				baseFailureModes[0],
				result,
				defaultProps.classifiedText
			)
		);
	});

	it("handleAddToEvalSet shows eval set error when success is false", async () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const onAddToEvalSet = vi
			.fn()
			.mockResolvedValue({ success: false, message: "Duplicate entry" });
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };

		const { findByText } = render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				onAddToEvalSet={onAddToEvalSet}
			/>
		);

		(await findByText("Add to eval set")).click();
		expect(await findByText("Duplicate entry")).toBeInTheDocument();
	});

	it("handleAddToEvalSet shows generic error when onAddToEvalSet throws", async () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const onAddToEvalSet = vi
			.fn()
			.mockRejectedValue(new Error("Network error"));
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };

		const { findByText } = render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				onAddToEvalSet={onAddToEvalSet}
			/>
		);

		(await findByText("Add to eval set")).click();
		expect(await findByText("Network error")).toBeInTheDocument();
	});

	it("handleWriteBack calls onWriteBack and shows success alert", async () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const onWriteBack = vi.fn().mockResolvedValue({ success: true });
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };
		const config = {
			...baseConfig,
			work_order_classification_field: "failureMode",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				config={config}
				onWriteBack={onWriteBack}
			/>
		);

		await act(async () => {
			screen.getByText("Save classification").click();
		});

		expect(
			screen.getByText("Classification saved successfully.")
		).toBeInTheDocument();
		expect(onWriteBack).toHaveBeenCalledWith("wo-1", "fm-bearing");
	});

	it("handleWriteBack shows error alert when onWriteBack returns failure", async () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const onWriteBack = vi.fn().mockResolvedValue({ success: false });
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };
		const config = {
			...baseConfig,
			work_order_classification_field: "failureMode",
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
				isConnected
				config={config}
				onWriteBack={onWriteBack}
			/>
		);

		await act(async () => {
			screen.getByText("Save classification").click();
		});

		expect(
			screen.getByText("Update failed. Please try again.")
		).toBeInTheDocument();
	});

	describe("write-back and eval-set safeguards", () => {
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-1", name: "Test WO" };
		const writableConfig = {
			...baseConfig,
			work_order_classification_field: "failureMode",
		};

		it("hides write-back when the classification field is whitespace", () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					config={{ ...baseConfig, work_order_classification_field: "   " }}
				/>
			);

			expect(
				screen.queryByText("Save classification to CDF")
			).not.toBeInTheDocument();
			expect(screen.getByText("Add to eval set")).toBeInTheDocument();
		});

		it("disables Add to eval set while the request is pending", async () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
			let finish!: (value: { success: boolean }) => void;
			const onAddToEvalSet = vi.fn(
				() =>
					new Promise<{ success: boolean }>((resolve) => {
						finish = resolve;
					})
			);

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					onAddToEvalSet={onAddToEvalSet}
				/>
			);

			await act(async () => {
				screen.getByText("Add to eval set").click();
			});

			const pending = screen.getByRole("button", {
				name: "Adding to eval set...",
			});
			expect(pending).toBeDisabled();
			await act(async () => {
				pending.click();
			});
			expect(onAddToEvalSet).toHaveBeenCalledOnce();

			await act(async () => {
				finish({ success: true });
			});
			expect(screen.getByText("Add to eval set")).toBeEnabled();
		});

		it("re-enables Add to eval set after a failed request", async () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
			const onAddToEvalSet = vi
				.fn()
				.mockRejectedValue(new Error("Network error"));

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					onAddToEvalSet={onAddToEvalSet}
				/>
			);

			await act(async () => {
				screen.getByText("Add to eval set").click();
			});

			expect(screen.getByText("Add to eval set")).toBeEnabled();
		});

		it("renders the specific CDF error returned by write-back", async () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
			const onWriteBack = vi.fn().mockResolvedValue({
				success: false,
				error: "403 Missing dataModelInstances:write",
			});

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					config={writableConfig}
					onWriteBack={onWriteBack}
				/>
			);

			await act(async () => {
				screen.getByText("Save classification").click();
			});

			expect(
				screen.getByText("403 Missing dataModelInstances:write")
			).toBeInTheDocument();
			expect(
				screen.queryByText("Update failed. Please try again.")
			).not.toBeInTheDocument();
		});

		it("shows an error instead of throwing when write-back rejects", async () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
			const onWriteBack = vi.fn().mockRejectedValue(new Error("Network down"));

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					config={writableConfig}
					onWriteBack={onWriteBack}
				/>
			);

			await act(async () => {
				screen.getByText("Save classification").click();
			});

			expect(screen.getByText("Network down")).toBeInTheDocument();
			expect(screen.getByText("Save classification to CDF")).not.toBeDisabled();
		});

		it("shows an error instead of throwing when the YAML download rejects", async () => {
			mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
			const onDownloadEvalYaml = vi
				.fn()
				.mockRejectedValue(new Error("Invalid eval set YAML format"));

			render(
				<ResultsPanel
					{...defaultProps}
					result={result}
					selectedWorkOrder={workOrder}
					isConnected
					onDownloadEvalYaml={onDownloadEvalYaml}
				/>
			);

			await act(async () => {
				screen.getByText("Download eval set YAML").click();
			});

			expect(
				screen.getByText("Invalid eval set YAML format")
			).toBeInTheDocument();
		});
	});

	it("shows work order externalId when selectedWorkOrder has one", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const workOrder: WorkOrder = { externalId: "wo-123", name: "Test WO" };

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				selectedWorkOrder={workOrder}
			/>
		);
		expect(screen.getByText("wo-123")).toBeInTheDocument();
	});

	it("shows filter collapsible when was_filtered is true in rawResponse", () => {
		mockedGetFailureModeById.mockReturnValue(baseFailureModes[0]);
		const result: ClassificationResult = {
			failure_mode_external_id: "fm-bearing",
			failure_mode_name: "Bearing Failure",
			reasoning: "Test",
		};
		const rawResponse = {
			text: "",
			filtering_metadata: {
				was_filtered: true,
				filtered_failure_modes: 3,
				total_failure_modes: 10,
				asset_class_used: "Pump",
			},
		};

		render(
			<ResultsPanel
				{...defaultProps}
				result={result}
				rawResponse={rawResponse}
			/>
		);
		expect(screen.getByText(/Filter applied/)).toBeInTheDocument();
	});
});
