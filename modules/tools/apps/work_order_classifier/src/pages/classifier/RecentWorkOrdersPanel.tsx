import {
	Alert,
	AlertDescription,
	AlertTitle,
	Label,
} from "@cognite/aura/components";
import type { Virtualizer } from "@tanstack/react-virtual";
import type { RefObject } from "react";
import { getAppConfig } from "@/app-config/runtime";
import { Button, Input } from "@/components/ui";
import { EmptyState, SelectedWorkOrderDetails } from "../../components";
import type { FailureMode, WorkOrder } from "../../types";
import { RecentAssetClassFilter } from "./RecentAssetClassFilter";
import { RecentWorkOrderList } from "./RecentWorkOrderList";

interface RecentWorkOrdersPanelProps {
	recentLimit: number;
	onRecentLimitChange: (value: number) => void;
	assetClassNames: string[];
	recentAssetClasses: string[];
	onRecentAssetClassesChange: (updater: (prev: string[]) => string[]) => void;
	canFetch: boolean;
	isFetching: boolean;
	onFetch: () => void;
	selectedWorkOrder: WorkOrder | null;
	onClassifySelected: () => void;
	onClearSelected: () => void;
	isClassifying: boolean;
	fetchError: string | null;
	hasFetchedRecent: boolean;
	recentWorkOrders: WorkOrder[];
	failureModes: FailureMode[];
	listRef: RefObject<HTMLDivElement | null>;
	rowVirtualizer: Virtualizer<HTMLDivElement, Element>;
	onClassifyWorkOrder: (workOrder: WorkOrder) => void;
}

export function RecentWorkOrdersPanel({
	recentLimit,
	onRecentLimitChange,
	assetClassNames,
	recentAssetClasses,
	onRecentAssetClassesChange,
	canFetch,
	isFetching,
	onFetch,
	selectedWorkOrder,
	onClassifySelected,
	onClearSelected,
	isClassifying,
	fetchError,
	hasFetchedRecent,
	recentWorkOrders,
	failureModes,
	listRef,
	rowVirtualizer,
	onClassifyWorkOrder,
}: RecentWorkOrdersPanelProps) {
	const pageLimit = getAppConfig().fetch.pageLimit;
	const showEmpty =
		hasFetchedRecent &&
		!isFetching &&
		!fetchError &&
		!selectedWorkOrder &&
		recentWorkOrders.length === 0;
	const showList = !selectedWorkOrder && recentWorkOrders.length > 0;

	return (
		<>
			<p className="text-xs text-muted-foreground">
				Fetch recent work orders, then click Classify on any row to run
				classification.
			</p>
			<div className="flex w-fit items-end gap-2">
				<div>
					<Label htmlFor="classifier-recent-limit" className="block">
						Number to show
					</Label>
					<Input
						id="classifier-recent-limit"
						type="number"
						min={1}
						max={pageLimit}
						value={recentLimit === 0 ? "" : recentLimit}
						onChange={(e) => onRecentLimitChange(Number(e.target.value) || 0)}
						className="mt-1 w-24"
						aria-label="Number of recent work orders to show"
					/>
				</div>
				<RecentAssetClassFilter
					assetClassNames={assetClassNames}
					recentAssetClasses={recentAssetClasses}
					onRecentAssetClassesChange={onRecentAssetClassesChange}
				/>
				<div>
					<Button
						variant="outline"
						size="default"
						className="shrink-0 min-w-[7.5rem]"
						disabled={
							!canFetch ||
							isFetching ||
							recentLimit < 1 ||
							recentLimit > pageLimit
						}
						onClick={onFetch}
					>
						{isFetching ? "Fetching..." : "Fetch Recent"}
					</Button>
				</div>
			</div>
			{selectedWorkOrder && (
				<SelectedWorkOrderDetails
					workOrder={selectedWorkOrder}
					onClassify={onClassifySelected}
					onClear={onClearSelected}
					isClassifying={isClassifying}
				/>
			)}
			{fetchError && (
				<Alert variant="error" aria-live="polite">
					<AlertTitle>Fetch failed</AlertTitle>
					<AlertDescription>{fetchError}</AlertDescription>
				</Alert>
			)}
			{showEmpty && (
				<EmptyState
					title="No work orders found"
					description="Try adjusting your asset class filter, increasing the number to show, or checking your configuration."
				/>
			)}
			{showList && (
				<RecentWorkOrderList
					recentWorkOrders={recentWorkOrders}
					failureModes={failureModes}
					listRef={listRef}
					rowVirtualizer={rowVirtualizer}
					onClassifyWorkOrder={onClassifyWorkOrder}
					isClassifying={isClassifying}
				/>
			)}
		</>
	);
}
