import { AgentAvailabilityAlert } from "@/components/layout/AgentAvailabilityAlert";
import { ErrorAlert } from "@/components/ui/ErrorAlert";
import { LoadingRow } from "@/components/ui/LoadingRow";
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
				<LoadingRow message={loadingMessage} className="py-12" />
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
				<ErrorAlert
					title="Evidence retrieval failed"
					message={error.message}
					onRetry={onRetryRetrieval}
					isRetrying={isFetching}
				/>
			)}

			{agentRetrievalIncomplete && (
				<ErrorAlert
					title="Evidence retrieval did not complete"
					message="The data retrieval agent did not return evidence. Retry to run the agent again."
					onRetry={onRetryRetrieval}
					isRetrying={isFetching}
				/>
			)}
		</>
	);
}
