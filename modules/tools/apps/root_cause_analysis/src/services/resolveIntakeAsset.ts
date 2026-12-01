import type { CogniteClient } from '@cognite/sdk';

import { fetchAssetDetails } from '@/services/fetchAssetDetails';
import type { AssetSummary, ResolvedAsset } from '@/types/asset';

export async function resolveAssetFromRef(
  sdk: CogniteClient,
  space: string,
  externalId: string,
): Promise<AssetSummary> {
  const resolved = await fetchAssetDetails(sdk, { space, externalId });
  return resolvedAssetToSummary(resolved);
}

export function resolvedAssetToSummary(resolved: ResolvedAsset): AssetSummary {
  const sourceIdValue = resolved.properties.sourceId;
  return {
    space: resolved.space,
    externalId: resolved.externalId,
    name: resolved.name,
    description: resolved.description,
    ...(typeof sourceIdValue === 'string' && sourceIdValue.trim()
      ? { sourceId: sourceIdValue.trim() }
      : {}),
  };
}
