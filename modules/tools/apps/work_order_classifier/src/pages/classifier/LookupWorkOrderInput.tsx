import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import { Button, Input } from "@/components/ui";
import { SelectedWorkOrderDetails } from "../../components";
import type { WorkOrder } from "../../types";

interface LookupWorkOrderInputProps {
	workOrderId: string;
	onWorkOrderIdChange: (value: string) => void;
	canFetch: boolean;
	isFetching: boolean;
	fetchError: string | null;
	onFetch: () => void;
	selectedWorkOrder: WorkOrder | null;
	onClassify: () => void;
	onClear: () => void;
	isClassifying: boolean;
}

export function LookupWorkOrderInput({
	workOrderId,
	onWorkOrderIdChange,
	canFetch,
	isFetching,
	fetchError,
	onFetch,
	selectedWorkOrder,
	onClassify,
	onClear,
	isClassifying,
}: LookupWorkOrderInputProps) {
	const canSubmit = canFetch && Boolean(workOrderId.trim()) && !isFetching;
	return (
		<>
			<p className="text-xs text-muted-foreground">
				Enter a work order ID and fetch it, then use the Classify button below.
			</p>
			<div className="flex w-fit items-center gap-2">
				<Input
					type="text"
					className="max-w-xs"
					placeholder="Work order ID"
					value={workOrderId}
					onChange={(e) => onWorkOrderIdChange(e.target.value)}
					onKeyDown={(e) => {
						if (e.key === "Enter" && canSubmit) onFetch();
					}}
					aria-label="Work order ID for lookup"
					aria-describedby="lookup-keyboard-hint"
					id="classifier-wo-lookup"
				/>
				<Button
					variant="outline"
					className="w-24 shrink-0"
					disabled={!canSubmit}
					onClick={onFetch}
				>
					{isFetching ? "Fetching..." : "Fetch"}
				</Button>
			</div>
			<p
				id="lookup-keyboard-hint"
				className="-mt-1 text-[11px] text-muted-foreground"
			>
				Press{" "}
				<kbd className="rounded border border-border bg-muted px-1 py-0.5 font-mono text-[10px] text-foreground">
					↵ Enter
				</kbd>{" "}
				to fetch
			</p>
			{fetchError && (
				<Alert variant="error" aria-live="polite">
					<AlertTitle>Fetch failed</AlertTitle>
					<AlertDescription>{fetchError}</AlertDescription>
				</Alert>
			)}
			{selectedWorkOrder && (
				<SelectedWorkOrderDetails
					workOrder={selectedWorkOrder}
					onClassify={onClassify}
					onClear={onClear}
					isClassifying={isClassifying}
				/>
			)}
		</>
	);
}
