import { ChevronDown, ChevronUp, Loader2, RefreshCw } from "lucide-react";
import { Button } from "@/components/ui";

interface AgentActionToolbarProps {
	isUpdating: boolean;
	isDisabled?: boolean;
	showUpdatePanel: boolean;
	onToggleUpdate: () => void;
}

export function AgentActionToolbar({
	isUpdating,
	isDisabled = false,
	showUpdatePanel,
	onToggleUpdate,
}: AgentActionToolbarProps) {
	return (
		<div className="flex flex-wrap gap-2">
			<Button
				variant="outline"
				size="sm"
				onClick={onToggleUpdate}
				disabled={isUpdating || isDisabled}
				className="gap-1.5"
				aria-label="Update model and runtime"
				title="Update the deployed agent's model and runtime. Toolkit deploy overwrites these values."
			>
				{isUpdating ? (
					<Loader2 className="size-4 animate-spin" aria-hidden />
				) : (
					<RefreshCw className="size-4" aria-hidden />
				)}
				{isUpdating ? "Updating…" : "Update model"}
				{showUpdatePanel ? (
					<ChevronUp className="size-3.5 ml-0.5" aria-hidden />
				) : (
					<ChevronDown className="size-3.5 ml-0.5" aria-hidden />
				)}
			</Button>
		</div>
	);
}
