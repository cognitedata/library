import "@testing-library/jest-dom/vitest";
import type { VirtualItem, Virtualizer } from "@tanstack/react-virtual";
import { fireEvent, render, screen } from "@testing-library/react";
import { createRef } from "react";
import { describe, expect, it, vi } from "vitest";
import type { FailureMode, WorkOrder } from "../../types";

// Component barrel double to isolate the list from row markup.
vi.mock("../../components", () => ({
	WorkOrderTableHeader: () => (
		<tr>
			<th>Work order text</th>
		</tr>
	),
	WorkOrderRow: ({
		workOrder,
		onClassify,
		canClassify,
		isClassifying,
	}: {
		workOrder: WorkOrder;
		onClassify: () => void;
		canClassify: boolean;
		isClassifying: boolean;
	}) => (
		<tr>
			<td>{workOrder.text}</td>
			<td>
				<button
					type="button"
					disabled={isClassifying || !canClassify}
					onClick={onClassify}
				>
					Classify
				</button>
			</td>
		</tr>
	),
}));

import { RecentWorkOrderList } from "./RecentWorkOrderList";

type RowVirtualizer = Virtualizer<HTMLDivElement, Element>;

function readVirtualItems(
	items: VirtualItem[]
): RowVirtualizer["getVirtualItems"] {
	return Object.assign(() => items, { updateDeps: () => {} });
}

/** The list only reads these two methods. The return type stays the production prop type. */
function virtualizer(
	items: Pick<VirtualItem, "index" | "start" | "end" | "key">[],
	totalSize: number
): RowVirtualizer {
	const virtualItems: VirtualItem[] = items.map((item) => ({
		...item,
		size: item.end - item.start,
		lane: 0,
	}));
	const rowVirtualizer = {
		getVirtualItems: readVirtualItems(virtualItems),
		getTotalSize: () => totalSize,
	} satisfies Pick<RowVirtualizer, "getVirtualItems" | "getTotalSize">;
	return rowVirtualizer as RowVirtualizer;
}

const workOrders: WorkOrder[] = [
	{ externalId: "wo-1", text: "Replace seal" },
	{ externalId: "wo-2", text: "Inspect valve" },
];

const generalFailureModes: FailureMode[] = [
	{
		name: "Leak",
		description: "Leaking",
		relevant_asset_classes: [],
		externalId: "leak",
	},
];

describe("RecentWorkOrderList", () => {
	it("renders virtual rows and spacer heights", () => {
		render(
			<RecentWorkOrderList
				recentWorkOrders={workOrders}
				listRef={createRef<HTMLDivElement>()}
				rowVirtualizer={virtualizer(
					[{ index: 0, start: 12, end: 40, key: "row-0" }],
					100
				)}
				failureModes={generalFailureModes}
				onClassifyWorkOrder={vi.fn()}
				isClassifying={false}
			/>
		);

		expect(
			screen.getByRole("table", { name: "Recent work orders" })
		).toBeInTheDocument();
		expect(screen.getByText("Replace seal")).toBeInTheDocument();
		const spacers = screen
			.getAllByRole("row")
			.filter((row) => row.querySelector("td:empty, td:not(:has(*))"));
		const heights = [...document.querySelectorAll("tr")].map(
			(row) => (row as HTMLElement).style.height
		);
		expect(heights).toContain("12px");
		expect(heights).toContain("60px");
		expect(spacers.length).toBeGreaterThan(0);
	});

	it("omits spacers when there are no virtual rows", () => {
		render(
			<RecentWorkOrderList
				recentWorkOrders={workOrders}
				listRef={createRef<HTMLDivElement>()}
				rowVirtualizer={virtualizer([], 0)}
				failureModes={generalFailureModes}
				onClassifyWorkOrder={vi.fn()}
				isClassifying={false}
			/>
		);

		expect(screen.queryByText("Replace seal")).not.toBeInTheDocument();
		expect(document.querySelectorAll("tr[style]")).toHaveLength(0);
	});

	it("classifies the work order for the clicked row", () => {
		const onClassifyWorkOrder = vi.fn();
		render(
			<RecentWorkOrderList
				recentWorkOrders={workOrders}
				listRef={createRef<HTMLDivElement>()}
				rowVirtualizer={virtualizer(
					[{ index: 1, start: 0, end: 100, key: "row-1" }],
					100
				)}
				failureModes={generalFailureModes}
				onClassifyWorkOrder={onClassifyWorkOrder}
				isClassifying={false}
			/>
		);

		fireEvent.click(screen.getByRole("button", { name: "Classify" }));
		expect(onClassifyWorkOrder).toHaveBeenCalledWith(workOrders[1]);
	});

	it("disables Classify for a row whose asset class has no matching failure modes", () => {
		const pumpOnly: FailureMode[] = [
			{
				name: "Bearing",
				description: "Bearing worn",
				relevant_asset_classes: ["Pump"],
				externalId: "bearing",
			},
		];
		const rows: WorkOrder[] = [
			{ externalId: "wo-pump", text: "Pump row", asset_class: "Pump" },
			{ externalId: "wo-valve", text: "Valve row", asset_class: "Valve" },
			{ externalId: "wo-unknown", text: "Unknown row" },
		];
		render(
			<RecentWorkOrderList
				recentWorkOrders={rows}
				listRef={createRef<HTMLDivElement>()}
				rowVirtualizer={virtualizer(
					[
						{ index: 0, start: 0, end: 20, key: "r0" },
						{ index: 1, start: 20, end: 40, key: "r1" },
						{ index: 2, start: 40, end: 60, key: "r2" },
					],
					60
				)}
				failureModes={pumpOnly}
				onClassifyWorkOrder={vi.fn()}
				isClassifying={false}
			/>
		);

		const [pump, valve, unknown] = screen.getAllByRole("button", {
			name: "Classify",
		});
		expect(pump).toBeEnabled();
		expect(valve).toBeDisabled();
		expect(unknown).toBeEnabled();
	});

	it("disables every row when no failure modes are configured", () => {
		render(
			<RecentWorkOrderList
				recentWorkOrders={workOrders}
				listRef={createRef<HTMLDivElement>()}
				rowVirtualizer={virtualizer(
					[{ index: 0, start: 0, end: 20, key: "r0" }],
					20
				)}
				failureModes={[]}
				onClassifyWorkOrder={vi.fn()}
				isClassifying={false}
			/>
		);

		expect(screen.getByRole("button", { name: "Classify" })).toBeDisabled();
	});
});
