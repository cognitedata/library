import type { CogniteClient } from '@cognite/sdk';

import { getRelatedAssetView, type RelatedAssetInstanceType } from '@/services/cdfViews';
import { toDmsViewSource, type ViewRef } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';
import type { ResolvedAsset } from '@/types/asset';
import type { RelatedAssetRef } from '@/types/evidence';
import { extractScalarProperties } from '@/utils/assetProperties';
import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

const INSTANCE_RETRIEVE_BATCH_SIZE = 100;

type InstanceIdRef = InstanceDirectRef;

function instanceRefKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

function chunk<T>(items: readonly T[], size: number): T[][] {
  const batches: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }
  return batches;
}

function readViewProperties(
  properties: Record<string, Record<string, Record<string, unknown>>> | undefined,
  view: ViewRef,
): Record<string, unknown> {
  const viewKey = `${view.externalId}/${view.version}`;
  return properties?.[view.space]?.[viewKey] ?? {};
}

function resolvedAssetFromNode(
  item: {
    space: string;
    externalId: string;
    properties?: Record<string, Record<string, Record<string, unknown>>>;
  },
  view: ViewRef & { entityLabel: string },
  fallbackExternalId: string,
): ResolvedAsset {
  const rawProps = readViewProperties(
    item.properties as Record<string, Record<string, Record<string, unknown>>> | undefined,
    view,
  );
  const nameValue = rawProps.name;
  const descriptionValue = rawProps.description;

  const name = String(
    typeof nameValue === 'string'
      ? nameValue
      : typeof descriptionValue === 'string'
        ? descriptionValue
        : fallbackExternalId,
  );
  const description = String(typeof descriptionValue === 'string' ? descriptionValue : '');

  return {
    space: item.space,
    externalId: item.externalId,
    name,
    description,
    properties: extractScalarProperties(rawProps),
  };
}

/** Batch-resolve related asset/equipment nodes for a single view type. */
export async function fetchRelatedInstancesWithView(
  sdk: CogniteClient,
  refs: readonly InstanceIdRef[],
  type: RelatedAssetInstanceType,
): Promise<Map<string, ResolvedAsset>> {
  const byKey = new Map<string, ResolvedAsset>();
  if (refs.length === 0) return byKey;

  const view = getRelatedAssetView(type);
  const source = toDmsViewSource(view);
  const batches = chunk(refs, INSTANCE_RETRIEVE_BATCH_SIZE);

  await Promise.all(
    batches.map(async (batch) => {
      const response = await cdfTaskRunner.schedule(() =>
        sdk.instances.retrieve({
          items: batch.map((ref) => ({
            instanceType: 'node' as const,
            space: ref.space,
            externalId: ref.externalId,
          })),
          sources: [{ source }],
        }),
      );

      for (const item of response.items) {
        byKey.set(
          instanceRefKey(item.space, item.externalId),
          resolvedAssetFromNode(item, view, item.externalId),
        );
      }
    }),
  );

  return byKey;
}

export async function fetchRelatedInstanceDetails(
  sdk: CogniteClient,
  ref: RelatedAssetRef,
): Promise<ResolvedAsset> {
  const view = getRelatedAssetView(ref.type);
  const byKey = await fetchRelatedInstancesWithView(sdk, [ref], ref.type);
  const resolved = byKey.get(instanceRefKey(ref.space, ref.externalId));
  if (!resolved) {
    throw new Error(`${view.entityLabel} not found: ${ref.space}/${ref.externalId}`);
  }
  return resolved;
}
