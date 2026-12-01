import "@testing-library/jest-dom/vitest";
import type { VirtualItem, Virtualizer } from "@tanstack/react-virtual";
import { fireEvent, render, screen } from "@testing-library/react";
import { createRef } from "react";
import { describe, expect, it, vi } from "vitest";
import type { WorkOrder } from "../../types";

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
		isClassifying,
	}: {
		workOrder: WorkOrder;
		onClassify: () => void;
		isClassifying: boolean;
	}) => (
		<tr>
			<td>{workOrder.text}</td>
			<td>
				<button type="button" disabled={isClassifying} onClick={onClassify}>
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
				onClassifyWorkOrder={onClassifyWorkOrder}
				isClassifying={false}
			/>
		);

		fireEvent.click(screen.getByRole("button", { name: "Classify" }));
		expect(onClassifyWorkOrder).toHaveBeenCalledWith(workOrders[1]);
	});
});
