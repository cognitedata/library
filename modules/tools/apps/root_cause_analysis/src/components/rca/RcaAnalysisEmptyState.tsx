import { EmptyStateWithAction } from "@/components/ui/EmptyStateWithAction";
import { LoadingRow } from "@/components/ui/LoadingRow";

interface RcaAnalysisEmptyStateProps {
	variant: "no-investigation" | "hydrating" | "no-evidence";
	onAction?: () => void;
}

export function RcaAnalysisEmptyState({
	variant,
	onAction,
}: RcaAnalysisEmptyStateProps) {
	if (variant === "hydrating") {
		return (
			<LoadingRow
				message="Loading saved evidence…"
				className="flex-1 justify-center p-8"
			/>
		);
	}

	const message =
		variant === "no-investigation"
			? "Start an investigation and complete data retrieval before RCA analysis."
			: "No evidence corpus cached for this asset. Run data retrieval first.";
	const actionLabel =
		variant === "no-investigation" ? "Back to intake" : "Go to data retrieval";

	return (
		<EmptyStateWithAction
			message={message}
			actionLabel={actionLabel}
			onAction={onAction}
		/>
	);
}
