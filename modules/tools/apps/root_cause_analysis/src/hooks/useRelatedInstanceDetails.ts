import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useQuery } from '@tanstack/react-query';

import { fetchRelatedInstanceDetails } from '@/services/fetchRelatedInstanceDetails';
import type { ResolvedAsset } from '@/types/asset';
import type { RelatedAssetRef } from '@/types/evidence';

export function useRelatedInstanceDetails(ref: RelatedAssetRef | null) {
  const sdk = useCogniteSdk();

  return useQuery<ResolvedAsset, Error>({
    queryKey: ['related-instance-details', ref?.type, ref?.space, ref?.externalId],
    queryFn: async () => {
      if (!sdk) throw new Error('CogniteClient not available');
      if (!ref) throw new Error('Instance reference is required');
      return fetchRelatedInstanceDetails(sdk, ref);
    },
    enabled: Boolean(sdk && ref),
    staleTime: 60_000,
  });
}
