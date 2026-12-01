import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useQuery } from '@tanstack/react-query';

import type { InstanceRef } from '@/services/dataRetrievalTypes';
import type { InstanceKind } from '@/services/fetchInstanceDetails';
import { fetchInstancePreviewDetails } from '@/services/fetchInstancePreviewDetails';
import type { ResolvedAsset } from '@/types/asset';

export function useInstancePreviewDetails(ref: InstanceRef | null, kind: InstanceKind) {
  const sdk = useCogniteSdk();

  return useQuery<ResolvedAsset, Error>({
    queryKey: ['instance-preview-details', kind, ref?.space, ref?.externalId],
    queryFn: async () => {
      if (!sdk) throw new Error('CogniteClient not available');
      if (!ref) throw new Error('Instance reference is required');
      return fetchInstancePreviewDetails(sdk, ref, kind);
    },
    enabled: Boolean(sdk && ref),
    staleTime: 60_000,
  });
}
