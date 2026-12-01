import type { CogniteClient } from '@cognite/sdk';

import { getInstancePreviewViewForKind } from '@/services/cdfViews';
import type { InstanceRef } from '@/services/dataRetrievalTypes';
import type { InstanceKind } from '@/services/fetchInstanceDetails';
import { fetchInstanceDetails } from '@/services/fetchInstanceDetails';
import type { ResolvedAsset } from '@/types/asset';
import { extractScalarProperties } from '@/utils/assetProperties';

export async function fetchInstancePreviewDetails(
  sdk: CogniteClient,
  ref: InstanceRef,
  kind: InstanceKind,
): Promise<ResolvedAsset> {
  const [enriched] = await fetchInstanceDetails(sdk, [ref], kind);
  if (!enriched) {
    const label =
      kind === 'notification'
        ? 'Notification'
        : kind === 'workOrder'
          ? 'Work order'
          : kind;
    throw new Error(`${label} not found: ${ref.space}/${ref.externalId}`);
  }

  return {
    space: enriched.space,
    externalId: enriched.externalId,
    name: enriched.name ?? enriched.externalId,
    description: enriched.description ?? '',
    properties: extractScalarProperties(enriched.properties),
  };
}

export function previewViewForKind(kind: 'notification' | 'workOrder') {
  return getInstancePreviewViewForKind(kind);
}
