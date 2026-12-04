import { AlertCircle, RefreshCw, Sparkles, X } from "lucide-react";
import { Button } from "@/components/ui/button";

export interface CreateSummaryHeaderProps {
	hasSelectedAgent: boolean;
	/** Why no agent is available (for example, it does not exist yet). */
	agentError: string | null;
	generationError: string | null;
	onClose: () => void;
	onRetryAgent?: () => void;
}

/** Title, agent/generation warnings, and close control for the create form. */
export function CreateSummaryHeader({
	hasSelectedAgent,
	agentError,
	generationError,
	onClose,
	onRetryAgent,
}: CreateSummaryHeaderProps) {
	return (
		<div className="mb-0! flex w-full flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
			<div className="flex flex-col gap-2 min-w-0 flex-1">
				<div className="flex flex-wrap items-center gap-3">
					<Sparkles className="w-5 h-5 text-primary shrink-0" />
					<h2 className="text-lg font-semibold text-foreground">
						Create new summary
					</h2>
				</div>
				{agentError && (
					<div
						role="alert"
						className="flex items-start justify-between gap-2 rounded-md bg-destructive/10 p-3 text-sm text-destructive"
					>
						<div className="flex items-start gap-2 min-w-0">
							<AlertCircle className="mt-0.5 h-4 w-4 shrink-0" aria-hidden />
							<span className="break-words">{agentError}</span>
						</div>
						{onRetryAgent && (
							<Button
								type="button"
								variant="outline"
								size="sm"
								onClick={onRetryAgent}
								className="h-7 shrink-0 gap-1.5 border-destructive/30 text-destructive hover:bg-destructive/10"
							>
								<RefreshCw className="h-3.5 w-3.5" aria-hidden />
								Retry
							</Button>
						)}
					</div>
				)}
				{!hasSelectedAgent && !agentError && (
					<span className="text-xs text-amber-600 flex items-center gap-1">
						<AlertCircle className="w-3 h-3 shrink-0" />
						No agent selected
					</span>
				)}
				{generationError && (
					<span className="text-xs text-destructive flex items-start gap-1">
						<AlertCircle className="w-3 h-3 shrink-0 mt-0.5" />
						<span className="break-words">{generationError}</span>
					</span>
				)}
			</div>
			<Button
				variant="ghost"
				size="sm"
				onClick={onClose}
				className="h-8 w-8 p-0 shrink-0 self-end sm:self-start"
				aria-label="Close create summary form"
			>
				<X className="h-4 w-4" aria-hidden />
			</Button>
		</div>
	);
}
