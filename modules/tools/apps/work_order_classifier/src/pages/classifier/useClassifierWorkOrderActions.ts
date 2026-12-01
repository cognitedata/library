import { useVirtualizer } from "@tanstack/react-virtual";
import { useCallback } from "react";
import type { WorkOrder } from "../../types";
import {
	getAssetClassForClassification,
	getWorkOrderText,
} from "../../utils/workOrder";

interface UseClassifierWorkOrderActionsParams {
	selectedWorkOrder: WorkOrder | null;
	setSelectedWorkOrder: (workOrder: WorkOrder | null) => void;
	classify: (text: string, assetClass: string) => Promise<void>;
	recentWorkOrders: WorkOrder[];
	recentListRef: React.RefObject<HTMLDivElement | null>;
}

export function useClassifierWorkOrderActions({
	selectedWorkOrder,
	setSelectedWorkOrder,
	classify,
	recentWorkOrders,
	recentListRef,
}: UseClassifierWorkOrderActionsParams) {
	const classifyWithWorkOrder = useCallback(
		async (text: string, assetClass: string, workOrder?: WorkOrder) => {
			if (workOrder) setSelectedWorkOrder(workOrder);
			await classify(text, assetClass);
		},
		[classify, setSelectedWorkOrder]
	);

	const classifySelected = useCallback(() => {
		if (!selectedWorkOrder) return;
		classifyWithWorkOrder(
			getWorkOrderText(selectedWorkOrder),
			getAssetClassForClassification(selectedWorkOrder),
			selectedWorkOrder
		);
	}, [classifyWithWorkOrder, selectedWorkOrder]);

	const classifyWorkOrder = useCallback(
		(workOrder: WorkOrder) =>
			classifyWithWorkOrder(
				getWorkOrderText(workOrder),
				getAssetClassForClassification(workOrder),
				workOrder
			),
		[classifyWithWorkOrder]
	);

	const rowVirtualizer = useVirtualizer({
		count: recentWorkOrders.length,
		getScrollElement: () => recentListRef.current,
		estimateSize: () => 60,
		overscan: 5,
	});

	return { classifySelected, classifyWorkOrder, rowVirtualizer };
}
