import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";
import { IconAlertCircle, IconRefresh } from "@tabler/icons-react";

import { AgentAvailabilityAlert } from "@/components/layout/AgentAvailabilityAlert";
import type { AgentAvailabilityIssue } from "@/services/agent/agentAvailabilityService";

export interface DataRetrievalStatusSectionProps {
	isLoadingEvidence: boolean;
	loadingMessage: string;
	agentsUnavailable: boolean;
	agentAvailabilityIssues: AgentAvailabilityIssue[];
	agentAvailabilityErrorMessage: string | undefined;
	isCheckingAgents: boolean;
	error: Error | null;
	isFetching: boolean;
	agentRetrievalIncomplete: boolean;
	onRetryAgentAvailability: () => void;
	onRetryRetrieval: () => void;
}

interface RetrievalAlertCardProps {
	title: string;
	message: string;
	onRetry: () => void;
	disabled: boolean;
}

function RetrievalAlertCard({
	title,
	message,
	onRetry,
	disabled,
}: RetrievalAlertCardProps) {
	return (
		<div
			role="alert"
			className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5"
		>
			<div className="flex items-start gap-3">
				<IconAlertCircle
					className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
					aria-hidden
				/>
				<div>
					<p className="text-sm font-medium text-destructive">{title}</p>
					<p className="mt-1 text-xs text-muted-foreground">{message}</p>
				</div>
			</div>
			<Button
				variant="secondary"
				className="self-start"
				onClick={onRetry}
				disabled={disabled}
			>
				<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
				Retry
			</Button>
		</div>
	);
}

export function DataRetrievalStatusSection({
	isLoadingEvidence,
	loadingMessage,
	agentsUnavailable,
	agentAvailabilityIssues,
	agentAvailabilityErrorMessage,
	isCheckingAgents,
	error,
	isFetching,
	agentRetrievalIncomplete,
	onRetryAgentAvailability,
	onRetryRetrieval,
}: DataRetrievalStatusSectionProps) {
	return (
		<>
			{isLoadingEvidence && (
				<div
					role="status"
					className="flex items-center gap-3 py-12 text-sm text-muted-foreground"
				>
					<Loader size={16} aria-hidden />
					{loadingMessage}
				</div>
			)}

			{agentsUnavailable && (
				<AgentAvailabilityAlert
					title="Cannot run data retrieval agent"
					description="CDF agent access is required before evidence can be gathered for this investigation."
					issues={agentAvailabilityIssues}
					queryErrorMessage={agentAvailabilityErrorMessage}
					onRetry={onRetryAgentAvailability}
					isRetrying={isCheckingAgents}
				/>
			)}

			{!isLoadingEvidence && !agentsUnavailable && error && (
				<RetrievalAlertCard
					title="Evidence retrieval failed"
					message={error.message}
					onRetry={onRetryRetrieval}
					disabled={isFetching}
				/>
			)}

			{agentRetrievalIncomplete && (
				<RetrievalAlertCard
					title="Evidence retrieval did not complete"
					message="The data retrieval agent did not return evidence. Retry to run the agent again."
					onRetry={onRetryRetrieval}
					disabled={isFetching}
				/>
			)}
		</>
	);
}
