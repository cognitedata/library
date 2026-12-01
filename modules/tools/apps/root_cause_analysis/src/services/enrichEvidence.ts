import type { CogniteClient } from '@cognite/sdk';

import { getRelatedAssetView, type RelatedAssetInstanceType } from '@/services/cdfViews';
import { 
  DATA_RETRIEVAL_REF_RESOURCE_DEFS,
  type InstanceRef,
  type ParsedEvidence,
  type ParsedEvidenceRefs,
} from '@/services/dataRetrievalTypes';
import {
  enrichedToInstanceRef,
  fetchInstanceDetails,
  type InstanceKind,
} from '@/services/fetchInstanceDetails';
import { toDmsViewSource, type ViewRef } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';
import type { RelatedAssetRef } from '@/types/evidence';
import { parseInstanceDirectRef } from '@/utils/cdfDirectRef';

const INSTANCE_RETRIEVE_BATCH_SIZE = 100;

type RetrievedProperties = RetrievedNameDescription & Record<string, unknown>;

interface RetrievedNameDescription {
  name?: string;
  description?: string;
}

function chunk<T>(items: T[], size: number): T[][] {
  const batches: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }
  return batches;
}

function instanceRefKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

function readViewProperties(
  properties: Record<string, Record<string, Record<string, unknown>>> | undefined,
  space: string,
  viewKey: string,
): Record<string, unknown> {
  return properties?.[space]?.[viewKey] ?? {};
}

function parseNameDescription(props: Record<string, unknown>): RetrievedNameDescription {
  const name =
    typeof props.name === 'string'
      ? props.name
      : typeof props.title === 'string'
        ? props.title
        : undefined;
  const description = typeof props.description === 'string' ? props.description : undefined;
  return { name, description };
}

async function retrieveManyWithView(
  sdk: CogniteClient,
  view: ViewRef,
  refs: InstanceRef[],
): Promise<Map<string, RetrievedProperties>> {
  const byKey = new Map<string, RetrievedProperties>();
  if (refs.length === 0) return byKey;

  const source = toDmsViewSource(view);
  const viewKey = `${view.externalId}/${view.version}`;
  const batches = chunk(refs, INSTANCE_RETRIEVE_BATCH_SIZE);

  await Promise.all(
    batches.map(async (batch) => {
      const response = await cdfTaskRunner.schedule(() =>
        sdk.instances.retrieve({
          items: batch.map((ref) => ({
            instanceType: 'node',
            space: ref.space,
            externalId: ref.externalId,
          })),
          sources: [{ source }],
        }),
      );

      for (const node of response.items) {
        const props = readViewProperties(
          node.properties as Record<string, Record<string, Record<string, unknown>>> | undefined,
          view.space,
          viewKey,
        );
        byKey.set(instanceRefKey(node.space, node.externalId), {
          ...props,
          ...parseNameDescription(props),
        });
      }
    }),
  );

  return byKey;
}

function mergeNameDescription<T extends InstanceRef>(
  ref: T,
  retrieved: RetrievedNameDescription | undefined,
): T {
  const name = ref.name ?? retrieved?.name ?? ref.externalId;
  const description = ref.description ?? retrieved?.description;
  return {
    ...ref,
    name,
    ...(description ? { description } : {}),
  };
}

async function enrichRefList(
  sdk: CogniteClient,
  refs: InstanceRef[],
  kind: InstanceKind,
): Promise<InstanceRef[]> {
  if (refs.length === 0) return refs;

  const enriched = await fetchInstanceDetails(sdk, refs, kind);

  if (kind === 'file') {
    // Files need category resolution (in fetchInstanceDetails) and mimeType description fallback.
    return enriched.map((item) => {
      const ref = enrichedToInstanceRef(item);
      const mimeType =
        typeof item.properties.mimeType === 'string' ? item.properties.mimeType : undefined;
      return {
        ...ref,
        ...(!ref.description && mimeType ? { description: mimeType } : {}),
      };
    });
  }

  const byKey = new Map(
    enriched.map((item) => [instanceRefKey(item.space, item.externalId), item]),
  );
  return refs.map((ref) => {
    const item = byKey.get(instanceRefKey(ref.space, ref.externalId));
    return item ? enrichedToInstanceRef(item) : ref;
  });
}

async function enrichParsedRefs(
  sdk: CogniteClient,
  evidence: ParsedEvidenceRefs,
): Promise<ParsedEvidenceRefs> {
  const entries = await Promise.all(
    DATA_RETRIEVAL_REF_RESOURCE_DEFS.map(async (def) => {
      const enriched = await enrichRefList(sdk, evidence[def.id], def.instanceKind);
      return [def.id, enriched] as const;
    }),
  );

  const enrichedRefs = {} as ParsedEvidenceRefs;
  for (const [id, refs] of entries) {
    enrichedRefs[id] = refs;
  }
  return enrichedRefs;
}

async function enrichRelatedAssetRefs(
  sdk: CogniteClient,
  relatedAssets: RelatedAssetRef[],
): Promise<RelatedAssetRef[]> {
  if (relatedAssets.length === 0) return relatedAssets;

  const refsByType = new Map<RelatedAssetInstanceType, RelatedAssetRef[]>();
  for (const ref of relatedAssets) {
    const group = refsByType.get(ref.type);
    if (group) group.push(ref);
    else refsByType.set(ref.type, [ref]);
  }

  const detailsByKey = new Map<string, RetrievedProperties>();
  for (const [type, refs] of refsByType) {
    const retrieved = await retrieveManyWithView(sdk, getRelatedAssetView(type), refs);
    for (const [key, value] of retrieved) {
      detailsByKey.set(key, value);
    }
  }

  return relatedAssets.map((ref) =>
    mergeNameDescription(ref, detailsByKey.get(instanceRefKey(ref.space, ref.externalId))),
  );
}

/** Attach Cognite view metadata to agent evidence refs. */
export async function enrichEvidence(
  sdk: CogniteClient,
  evidence: ParsedEvidence,
): Promise<ParsedEvidence> {
  const [enrichedRefs, assets] = await Promise.all([
    enrichParsedRefs(sdk, evidence),
    enrichRelatedAssetRefs(sdk, evidence.assets),
  ]);

  return { ...enrichedRefs, assets };
}

// Re-export for file category parsing used in tests
export { parseInstanceDirectRef };
