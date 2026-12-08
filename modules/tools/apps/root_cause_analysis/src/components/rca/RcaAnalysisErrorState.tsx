import { Button } from "@cognite/aura/components/button";
import { IconAlertCircle, IconRefresh } from "@tabler/icons-react";

interface RcaAnalysisErrorStateProps {
	message: string;
	onRetry: () => void;
}

export function RcaAnalysisErrorState({
	message,
	onRetry,
}: RcaAnalysisErrorStateProps) {
	return (
		<div className="flex min-h-0 flex-1 items-center justify-center overflow-y-auto p-8">
			<div
				role="alert"
				className="flex w-full max-w-md flex-col items-center gap-4 rounded-lg border border-destructive/30 bg-destructive/10 p-6"
			>
				<IconAlertCircle className="h-8 w-8 text-destructive/70" aria-hidden />
				<p className="text-center text-sm text-muted-foreground">{message}</p>
				<Button variant="secondary" onClick={onRetry}>
					<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
					Retry
				</Button>
			</div>
		</div>
	);
}
