import { ErrorAlert } from "@/components/ui/ErrorAlert";
import type { AgentAvailabilityIssue } from "@/services/agent/agentAvailabilityService";

function describeIssue(issue: AgentAvailabilityIssue): string {
	switch (issue.kind) {
		case "config":
			return issue.message;
		case "missing":
			return `Missing CDF agents: ${issue.agentIds.join(", ")}. Deploy toolkit agents to this project (see README).`;
		case "request":
			return issue.message;
	}
}

export interface AgentAvailabilityAlertProps {
	title?: string;
	description?: string;
	issues: AgentAvailabilityIssue[];
	queryErrorMessage?: string;
	onRetry?: () => void;
	isRetrying?: boolean;
}

export function AgentAvailabilityAlert({
	title = "CDF agents unavailable",
	description = "This app requires the RCA toolkit agents in your CDF project before you can start an investigation.",
	issues,
	queryErrorMessage,
	onRetry,
	isRetrying = false,
}: AgentAvailabilityAlertProps) {
	const issueMessages = issues.map(describeIssue);
	const detailMessages = queryErrorMessage
		? [queryErrorMessage, ...issueMessages]
		: issueMessages;

	return (
		<ErrorAlert
			title={title}
			message={description}
			onRetry={onRetry ? () => void onRetry() : undefined}
			isRetrying={isRetrying}
		>
			{detailMessages.length > 0 && (
				<ul className="list-disc space-y-1 pl-5 text-xs text-muted-foreground">
					{detailMessages.map((message) => (
						<li key={message}>{message}</li>
					))}
				</ul>
			)}
		</ErrorAlert>
	);
}
