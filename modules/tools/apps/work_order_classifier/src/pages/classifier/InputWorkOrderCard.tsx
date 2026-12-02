import type { Virtualizer } from "@tanstack/react-virtual";
import { FileText } from "lucide-react";
import { BentoCell, DataCard } from "../../components";
import type { FailureMode, WorkOrder } from "../../types";
import { type InputMethod, InputMethodToggle } from "./InputMethodToggle";
import { LookupWorkOrderInput } from "./LookupWorkOrderInput";
import { ManualWorkOrderInput } from "./ManualWorkOrderInput";
import { RecentWorkOrdersPanel } from "./RecentWorkOrdersPanel";

export type { InputMethod } from "./InputMethodToggle";

interface InputWorkOrderCardProps {
	inputMethod: InputMethod;
	onInputMethodChange: (method: InputMethod) => void;
	workOrderText: string;
	onWorkOrderTextChange: (value: string) => void;
	assetClassNames: string[];
	selectedAssetClass: string;
	onAssetClassChange: (value: string) => void;
	canClassifyManual: boolean;
	isClassifying: boolean;
	onClassifyManual: () => void;
	workOrderId: string;
	onWorkOrderIdChange: (value: string) => void;
	canFetch: boolean;
	isFetching: boolean;
	onFetchById: () => void;
	selectedWorkOrder: WorkOrder | null;
	onClassifySelected: () => void;
	onClearSelected: () => void;
	recentLimit: number;
	onRecentLimitChange: (value: number) => void;
	recentAssetClasses: string[];
	onRecentAssetClassesChange: (updater: (prev: string[]) => string[]) => void;
	onFetchRecent: () => void;
	fetchError: string | null;
	hasFetchedRecent: boolean;
	recentWorkOrders: WorkOrder[];
	failureModes: FailureMode[];
	listRef: React.RefObject<HTMLDivElement | null>;
	rowVirtualizer: Virtualizer<HTMLDivElement, Element>;
	onClassifyWorkOrder: (workOrder: WorkOrder) => void;
}

/** Presentational work-order input card. Fetch and classify stay in the page hooks. */
export function InputWorkOrderCard({
	inputMethod,
	onInputMethodChange,
	workOrderText,
	onWorkOrderTextChange,
	assetClassNames,
	selectedAssetClass,
	onAssetClassChange,
	canClassifyManual,
	isClassifying,
	onClassifyManual,
	workOrderId,
	onWorkOrderIdChange,
	canFetch,
	isFetching,
	onFetchById,
	selectedWorkOrder,
	onClassifySelected,
	onClearSelected,
	recentLimit,
	onRecentLimitChange,
	recentAssetClasses,
	onRecentAssetClassesChange,
	onFetchRecent,
	fetchError,
	hasFetchedRecent,
	recentWorkOrders,
	failureModes,
	listRef,
	rowVirtualizer,
	onClassifyWorkOrder,
}: InputWorkOrderCardProps) {
	return (
		<BentoCell>
			<DataCard
				icon={FileText}
				title="Input Work Order"
				action={
					<InputMethodToggle
						inputMethod={inputMethod}
						onInputMethodChange={onInputMethodChange}
					/>
				}
			>
				<div className="flex flex-col gap-4 leading-relaxed">
					{inputMethod === "manual" && (
						<ManualWorkOrderInput
							workOrderText={workOrderText}
							onWorkOrderTextChange={onWorkOrderTextChange}
							assetClassNames={assetClassNames}
							selectedAssetClass={selectedAssetClass}
							onAssetClassChange={onAssetClassChange}
							canClassify={canClassifyManual}
							isClassifying={isClassifying}
							onClassify={onClassifyManual}
						/>
					)}
					{inputMethod === "lookup" && (
						<LookupWorkOrderInput
							workOrderId={workOrderId}
							onWorkOrderIdChange={onWorkOrderIdChange}
							canFetch={canFetch}
							isFetching={isFetching}
							fetchError={fetchError}
							onFetch={onFetchById}
							selectedWorkOrder={selectedWorkOrder}
							onClassify={onClassifySelected}
							onClear={onClearSelected}
							isClassifying={isClassifying}
						/>
					)}
					{inputMethod === "recent" && (
						<RecentWorkOrdersPanel
							recentLimit={recentLimit}
							onRecentLimitChange={onRecentLimitChange}
							assetClassNames={assetClassNames}
							recentAssetClasses={recentAssetClasses}
							onRecentAssetClassesChange={onRecentAssetClassesChange}
							canFetch={canFetch}
							isFetching={isFetching}
							onFetch={onFetchRecent}
							selectedWorkOrder={selectedWorkOrder}
							onClassifySelected={onClassifySelected}
							onClearSelected={onClearSelected}
							isClassifying={isClassifying}
							fetchError={fetchError}
							hasFetchedRecent={hasFetchedRecent}
							recentWorkOrders={recentWorkOrders}
							failureModes={failureModes}
							listRef={listRef}
							rowVirtualizer={rowVirtualizer}
							onClassifyWorkOrder={onClassifyWorkOrder}
						/>
					)}
				</div>
			</DataCard>
		</BentoCell>
	);
}
