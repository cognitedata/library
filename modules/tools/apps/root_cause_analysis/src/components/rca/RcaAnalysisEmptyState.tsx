import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";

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
			<div className="flex flex-1 items-center justify-center gap-3 p-8 text-sm text-muted-foreground">
				<Loader size={16} />
				Loading saved evidence…
			</div>
		);
	}

	const message =
		variant === "no-investigation"
			? "Start an investigation and complete data retrieval before RCA analysis."
			: "No evidence corpus cached for this asset. Run data retrieval first.";
	const actionLabel =
		variant === "no-investigation" ? "Back to intake" : "Go to data retrieval";

	return (
		<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
			<p className="text-sm text-muted-foreground">{message}</p>
			<Button variant="secondary" onClick={onAction}>
				{actionLabel}
			</Button>
		</div>
	);
}
