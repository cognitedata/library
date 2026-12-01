import { Loader } from '@cognite/aura/components/loader';
import type { ReactNode } from 'react';

import { AgentAvailabilityAlert } from '@/components/layout/AgentAvailabilityAlert';
import { useAgentAvailability } from '@/hooks/useAgentAvailability';

export function AgentAvailabilityGate({ children }: { children: ReactNode }) {
  const { data, isLoading, isFetching, isError, error, refetch } = useAgentAvailability();

  if (isLoading && !data) {
    return (
      <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-sm text-muted-foreground">
        <Loader size={20} />
        Checking CDF agents…
      </div>
    );
  }

  if (isError || data?.ok === false) {
    return (
      <div className="flex flex-1 items-center justify-center p-8">
        <div className="w-full max-w-lg">
          <AgentAvailabilityAlert
            issues={data?.issues ?? []}
            queryErrorMessage={isError ? error?.message : undefined}
            onRetry={() => void refetch()}
            isRetrying={isFetching}
          />
        </div>
      </div>
    );
  }

  if (!data) {
    return (
      <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-sm text-muted-foreground">
        <Loader size={20} />
        Checking CDF agents…
      </div>
    );
  }

  return children;
}
