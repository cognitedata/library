import "@testing-library/jest-dom/vitest";
import type { VirtualItem, Virtualizer } from "@tanstack/react-virtual";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { createRef, type ReactNode } from "react";
import { describe, expect, it, type Mock, vi } from "vitest";
import type { FailureMode, WorkOrder } from "../../types";

// App config double so the panel test does not read the data model.
vi.mock("@/app-config/runtime", () => ({
	getAppConfig: () => ({ fetch: { pageLimit: 50 } }),
}));

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	buttonVariants: () => "btn",
	Input: (props: React.InputHTMLAttributes<HTMLInputElement>) => (
		<input {...props} />
	),
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	DropdownMenu: ({ children }: { children: ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuTrigger: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	DropdownMenuContent: ({ children }: { children: ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuCheckboxItem: ({
		children,
		checked,
		onCheckedChange,
	}: {
		children: ReactNode;
		checked?: boolean;
		onCheckedChange?: (checked: boolean) => void;
	}) => (
		<button
			type="button"
			role="menuitemcheckbox"
			aria-checked={checked}
			onClick={() => onCheckedChange?.(!checked)}
		>
			{children}
		</button>
	),
}));

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		...props
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label htmlFor="asset-class" {...props}>
			{children}
		</label>
	),
	Alert: ({ children }: { children: ReactNode }) => (
		<div role="alert">{children}</div>
	),
	AlertTitle: ({ children }: { children: ReactNode }) => (
		<strong>{children}</strong>
	),
	AlertDescription: ({ children }: { children: ReactNode }) => (
		<span>{children}</span>
	),
}));

// Component barrel double to isolate the panel from row and empty-state markup.
vi.mock("../../components", () => ({
	EmptyState: ({
		title,
		description,
	}: {
		title: string;
		description: string;
	}) => (
		<div>
			<h2>{title}</h2>
			<p>{description}</p>
		</div>
	),
	SelectedWorkOrderDetails: ({
		onClassify,
		onClear,
	}: {
		onClassify: () => void;
		onClear: () => void;
	}) => (
		<div>
			<button type="button" onClick={onClassify}>
				Classify selected
			</button>
			<button type="button" onClick={onClear}>
				Clear selected
			</button>
		</div>
	),
	WorkOrderTableHeader: () => (
		<tr>
			<th>Work order text</th>
		</tr>
	),
	WorkOrderRow: ({
		workOrder,
		onClassify,
		canClassify,
	}: {
		workOrder: WorkOrder;
		onClassify: () => void;
		canClassify: boolean;
	}) => (
		<tr>
			<td>{workOrder.text}</td>
			<td>
				<button type="button" disabled={!canClassify} onClick={onClassify}>
					Classify row
				</button>
			</td>
		</tr>
	),
}));

import { RecentWorkOrdersPanel } from "./RecentWorkOrdersPanel";

type RowVirtualizer = Virtualizer<HTMLDivElement, Element>;

const virtualItems = [
	{ index: 0, start: 0, end: 20, key: "row-0", size: 20, lane: 0 },
] satisfies VirtualItem[];

function readVirtualItems(
	items: VirtualItem[]
): RowVirtualizer["getVirtualItems"] {
	return Object.assign(() => items, { updateDeps: () => {} });
}

const virtualizer = {
	getVirtualItems: readVirtualItems(virtualItems),
	getTotalSize: () => 20,
} satisfies Pick<
	RowVirtualizer,
	"getVirtualItems" | "getTotalSize"
> as RowVirtualizer;

const workOrder: WorkOrder = { externalId: "wo-1", text: "Replace seal" };

const failureModes: FailureMode[] = [
	{
		name: "Leak",
		description: "Leaking",
		relevant_asset_classes: [],
		externalId: "leak",
	},
];

function renderPanel(
	overrides: Partial<React.ComponentProps<typeof RecentWorkOrdersPanel>> = {}
) {
	const props: React.ComponentProps<typeof RecentWorkOrdersPanel> = {
		recentLimit: 10,
		onRecentLimitChange: vi.fn(),
		assetClassNames: ["Pump", "Unknown"],
		recentAssetClasses: [],
		onRecentAssetClassesChange: vi.fn(),
		canFetch: true,
		isFetching: false,
		onFetch: vi.fn(),
		selectedWorkOrder: null,
		onClassifySelected: vi.fn(),
		onClearSelected: vi.fn(),
		isClassifying: false,
		fetchError: null,
		hasFetchedRecent: false,
		recentWorkOrders: [],
		failureModes,
		listRef: createRef<HTMLDivElement>(),
		rowVirtualizer: virtualizer,
		onClassifyWorkOrder: vi.fn(),
		...overrides,
	};
	render(<RecentWorkOrdersPanel {...props} />);
	return props;
}

describe("RecentWorkOrdersPanel", () => {
	it("shows the empty state after a fetch with no rows", () => {
		renderPanel({ hasFetchedRecent: true, recentWorkOrders: [] });
		expect(
			screen.getByRole("heading", { name: "No work orders found" })
		).toBeInTheDocument();
		expect(
			screen.queryByRole("table", { name: "Recent work orders" })
		).not.toBeInTheDocument();
	});

	it("shows a fetch error and hides the empty state", () => {
		renderPanel({ hasFetchedRecent: true, fetchError: "Network down" });
		expect(screen.getByRole("alert")).toHaveTextContent("Fetch failed");
		expect(screen.getByRole("alert")).toHaveTextContent("Network down");
		expect(
			screen.queryByRole("heading", { name: "No work orders found" })
		).not.toBeInTheDocument();
	});

	it("toggles an asset class and classifies or clears the selection", () => {
		const props = renderPanel({
			selectedWorkOrder: workOrder,
			recentWorkOrders: [workOrder],
		});

		fireEvent.click(screen.getByRole("menuitemcheckbox", { name: "Pump" }));
		const update = (props.onRecentAssetClassesChange as Mock).mock
			.calls[0][0] as (prev: string[]) => string[];
		expect(update([])).toEqual(["Pump"]);
		expect(
			screen.queryByRole("menuitemcheckbox", { name: "Unknown" })
		).not.toBeInTheDocument();

		fireEvent.click(screen.getByRole("button", { name: "Classify selected" }));
		fireEvent.click(screen.getByRole("button", { name: "Clear selected" }));
		expect(props.onClassifySelected).toHaveBeenCalledOnce();
		expect(props.onClearSelected).toHaveBeenCalledOnce();
		expect(
			screen.queryByRole("table", { name: "Recent work orders" })
		).not.toBeInTheDocument();
	});

	it("lists fetched work orders and classifies a row", () => {
		const props = renderPanel({
			hasFetchedRecent: true,
			recentWorkOrders: [workOrder],
		});

		fireEvent.click(screen.getByRole("button", { name: "Classify row" }));
		expect(props.onClassifyWorkOrder).toHaveBeenCalledWith(workOrder);
		expect(
			screen.queryByRole("heading", { name: "No work orders found" })
		).not.toBeInTheDocument();
	});

	it("disables fetch while a request is in progress and reports an empty limit", () => {
		const onRecentLimitChange = vi.fn();
		renderPanel({ isFetching: true, recentLimit: 0, onRecentLimitChange });

		expect(screen.getByRole("button", { name: "Fetching..." })).toBeDisabled();
		const limit = screen.getByLabelText("Number of recent work orders to show");
		expect(limit).toHaveValue(null);
		fireEvent.change(limit, { target: { value: "4" } });
		expect(onRecentLimitChange).toHaveBeenCalledWith(4);
	});

	it.each([
		["above the page limit", 51],
		["below one", 0],
	])(
		"disables Fetch Recent when the number to show is %s",
		(_label, recentLimit) => {
			renderPanel({ recentLimit });
			expect(
				screen.getByRole("button", { name: "Fetch Recent" })
			).toBeDisabled();
		}
	);

	it("enables Fetch Recent at the page limit", () => {
		renderPanel({ recentLimit: 50 });
		expect(screen.getByRole("button", { name: "Fetch Recent" })).toBeEnabled();
	});

	it("forwards failure modes so rows without a matching mode cannot be classified", () => {
		renderPanel({
			hasFetchedRecent: true,
			recentWorkOrders: [workOrder],
			failureModes: [],
		});
		expect(screen.getByRole("button", { name: "Classify row" })).toBeDisabled();
	});
});
