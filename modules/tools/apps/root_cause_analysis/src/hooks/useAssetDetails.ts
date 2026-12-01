import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useQuery } from '@tanstack/react-query';

import { fetchAssetDetails } from '@/services/fetchAssetDetails';
import type { ResolvedAsset } from '@/types/asset';
import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export function useAssetDetails(ref: InstanceDirectRef | null) {
  const sdk = useCogniteSdk();

  return useQuery<ResolvedAsset, Error>({
    queryKey: ['asset-details', ref?.space, ref?.externalId],
    queryFn: async () => {
      if (!sdk) throw new Error('CogniteClient not available');
      if (!ref) throw new Error('Asset reference is required');
      return fetchAssetDetails(sdk, ref);
    },
    enabled: Boolean(sdk && ref),
    staleTime: 60_000,
  });
}
