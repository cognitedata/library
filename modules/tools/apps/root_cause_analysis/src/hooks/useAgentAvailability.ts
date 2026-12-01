import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useQuery } from '@tanstack/react-query';

import { checkAgentAvailability } from '@/services/agent/agentAvailabilityService';

export function useAgentAvailability() {
  const sdk = useCogniteSdk();

  return useQuery({
    queryKey: ['agent-availability', sdk?.project],
    queryFn: async () => {
      if (!sdk) throw new Error('CogniteClient not available');
      return checkAgentAvailability(sdk);
    },
    enabled: Boolean(sdk),
    staleTime: 5 * 60_000,
    retry: false,
  });
}
