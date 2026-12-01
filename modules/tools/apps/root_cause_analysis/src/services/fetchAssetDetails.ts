import type { CogniteClient } from '@cognite/sdk';

import { fetchRelatedInstanceDetails } from '@/services/fetchRelatedInstanceDetails';
import type { ResolvedAsset } from '@/types/asset';
import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export async function fetchAssetDetails(
  sdk: CogniteClient,
  ref: InstanceDirectRef,
): Promise<ResolvedAsset> {
  return fetchRelatedInstanceDetails(sdk, { ...ref, type: 'asset' });
}
