import type { Virtualizer } from "@tanstack/react-virtual";
import type { RefObject } from "react";
import { WorkOrderRow, WorkOrderTableHeader } from "../../components";
import { filterFailureModesByAssetClass } from "../../lib/classifier";
import type { FailureMode, WorkOrder } from "../../types";
import { getAssetClassForClassification } from "../../utils/workOrder";

interface RecentWorkOrderListProps {
	recentWorkOrders: WorkOrder[];
	failureModes: FailureMode[];
	listRef: RefObject<HTMLDivElement | null>;
	rowVirtualizer: Virtualizer<HTMLDivElement, Element>;
	onClassifyWorkOrder: (workOrder: WorkOrder) => void;
	isClassifying: boolean;
}

export function RecentWorkOrderList({
	recentWorkOrders,
	failureModes,
	listRef,
	rowVirtualizer,
	onClassifyWorkOrder,
	isClassifying,
}: RecentWorkOrderListProps) {
	const virtualItems = rowVirtualizer.getVirtualItems();
	const paddingTop = virtualItems.length > 0 ? virtualItems[0].start : 0;
	const paddingBottom =
		virtualItems.length > 0
			? rowVirtualizer.getTotalSize() - (virtualItems.at(-1)?.end ?? 0)
			: 0;

	return (
		<div
			ref={listRef}
			className="h-48 overflow-y-auto rounded-md border border-border"
		>
			<table aria-label="Recent work orders" className="w-full">
				<thead className="sticky top-0 z-10">
					<WorkOrderTableHeader />
				</thead>
				<tbody>
					{paddingTop > 0 && (
						<tr style={{ height: paddingTop }}>
							<td />
						</tr>
					)}
					{virtualItems.map((virtualRow) => {
						const workOrder = recentWorkOrders[virtualRow.index];
						return (
							<WorkOrderRow
								key={virtualRow.key}
								workOrder={workOrder}
								onClassify={() => onClassifyWorkOrder(workOrder)}
								canClassify={
									filterFailureModesByAssetClass(
										failureModes,
										getAssetClassForClassification(workOrder)
									).length > 0
								}
								isClassifying={isClassifying}
							/>
						);
					})}
					{paddingBottom > 0 && (
						<tr style={{ height: paddingBottom }}>
							<td />
						</tr>
					)}
				</tbody>
			</table>
		</div>
	);
}
