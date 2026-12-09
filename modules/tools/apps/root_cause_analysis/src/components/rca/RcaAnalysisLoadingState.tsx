import { AgentResolvingLoader } from "@/components/rca/AgentResolvingLoader";
import { LoadingRow } from "@/components/ui/LoadingRow";

interface RcaAnalysisLoadingStateProps {
	showCachedRcaLoading: boolean;
	progressMessage: string | null;
}

export function RcaAnalysisLoadingState({
	showCachedRcaLoading,
	progressMessage,
}: RcaAnalysisLoadingStateProps) {
	return (
		<div className="min-h-0 flex-1 overflow-y-auto bg-background p-6">
			<div className="mx-auto flex w-full max-w-4xl flex-col">
				<div className="rounded-lg border border-border bg-background p-6">
					{showCachedRcaLoading ? (
						<LoadingRow
							message="Loading saved RCA…"
							className="justify-center py-16"
						/>
					) : (
						<>
							<div className="animate-pulse space-y-5">
								<div className="h-4 w-2/5 rounded bg-muted/35" />
								<div className="space-y-2.5">
									<div className="h-3 w-full rounded bg-muted/25" />
									<div className="h-3 w-4/5 rounded bg-muted/25" />
								</div>
							</div>

							<AgentResolvingLoader message={progressMessage} />

							<div className="animate-pulse space-y-5">
								<div className="h-4 w-1/3 rounded bg-muted/35" />
								<div className="space-y-2.5">
									<div className="h-3 w-full rounded bg-muted/25" />
									<div className="h-3 w-3/4 rounded bg-muted/25" />
								</div>
							</div>
						</>
					)}
				</div>
			</div>
		</div>
	);
}
