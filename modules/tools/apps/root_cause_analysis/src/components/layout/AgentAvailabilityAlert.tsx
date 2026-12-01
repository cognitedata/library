import { Button } from '@cognite/aura/components/button';
import { IconAlertCircle, IconRefresh } from '@tabler/icons-react';

import type { AgentAvailabilityIssue } from '@/services/agent/agentAvailabilityService';

function describeIssue(issue: AgentAvailabilityIssue): string {
  switch (issue.kind) {
    case 'config':
      return issue.message;
    case 'missing':
      return `Missing CDF agents: ${issue.agentIds.join(', ')}. Deploy toolkit agents to this project (see README).`;
    case 'request':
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
  title = 'CDF agents unavailable',
  description = 'This app requires the RCA toolkit agents in your CDF project before you can start an investigation.',
  issues,
  queryErrorMessage,
  onRetry,
  isRetrying = false,
}: AgentAvailabilityAlertProps) {
  const issueMessages = issues.map(describeIssue);
  const detailMessages = queryErrorMessage ? [queryErrorMessage, ...issueMessages] : issueMessages;

  return (
    <div className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5">
      <div className="flex items-start gap-3">
        <IconAlertCircle className="mt-0.5 h-5 w-5 shrink-0 text-destructive" aria-hidden />
        <div className="space-y-2">
          <p className="text-sm font-medium text-destructive">{title}</p>
          <p className="text-sm text-muted-foreground">{description}</p>
          {detailMessages.length > 0 && (
            <ul className="list-disc space-y-1 pl-5 text-xs text-muted-foreground">
              {detailMessages.map((message) => (
                <li key={message}>{message}</li>
              ))}
            </ul>
          )}
        </div>
      </div>
      {onRetry && (
        <Button
          variant="secondary"
          className="self-start"
          onClick={() => void onRetry()}
          disabled={isRetrying}
        >
          <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
          Retry
        </Button>
      )}
    </div>
  );
}
