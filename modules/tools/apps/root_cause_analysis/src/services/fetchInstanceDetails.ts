import type { CogniteClient } from '@cognite/sdk';

import {
  COGNITE_FILE_VIEW,
  FILE_VIEW,
  resolveViewForInstanceKind,
  type InstanceKind,
} from '@/services/cdfViews';
import type { InstanceRef } from '@/services/dataRetrievalTypes';
import {
  enrichInstancesWithFileCategories,
  extractFileCategoryRef,
} from '@/services/fileCategory';
import type { FileCategoryInfo } from '@/services/fileCategory';
import { toDmsViewSource, type ViewRef } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';
import { isDisplayableProperty } from '@/utils/assetProperties';
import { type InstanceDirectRef, parseInstanceDirectRef } from '@/utils/cdfDirectRef';

export type { InstanceKind } from '@/services/cdfViews';

export type { FileCategoryInfo } from '@/services/fileCategory';

export interface EnrichedInstance extends InstanceRef {
  properties: Record<string, unknown>;
  /**
   * Sample point that triggered fetch of this LIMS result.
   * Not set by fetchInstanceDetails — must be assigned when merging limsResults
   * after a sample point is added (see specs/004-data-retrieval § LIMS).
   */
  sourceSamplePoint?: InstanceRef;
  linkedAssetRefs?: InstanceDirectRef[];
  fileCategory?: FileCategoryInfo;
  sourceCreatedTime?: string;
}

interface RetrievedItem {
  space: string;
  externalId: string;
  name?: string | null;
  description?: string | null;
  [key: string]: unknown;
}

function connectionItems(value: unknown): unknown[] {
  if (Array.isArray(value)) return value;
  if (value != null && typeof value === 'object') {
    const items = (value as Record<string, unknown>).items;
    if (Array.isArray(items)) return items;
  }
  return [];
}

export function extractLinkedAssetRefs(raw: Record<string, unknown>): InstanceDirectRef[] {
  const candidates = [
    ...connectionItems(raw.assets),
    ...connectionItems(raw.asset),
    ...connectionItems(raw.mainAsset),
  ];

  const seen = new Set<string>();
  const refs: InstanceDirectRef[] = [];

  for (const item of candidates) {
    const ref = parseInstanceDirectRef(item);
    if (!ref) continue;
    const key = `${ref.space}:${ref.externalId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    refs.push(ref);
  }

  return refs;
}

function retrievedItemFromNode(
  node: {
    externalId: string;
    space: string;
    properties?: Record<string, Record<string, Record<string, unknown>>>;
  },
  view: ViewRef,
): RetrievedItem | null {
  const viewKey = `${view.externalId}/${view.version}`;
  const props = node.properties?.[view.space]?.[viewKey] ?? {};

  return {
    externalId: node.externalId,
    space: node.space,
    name:
      typeof props.name === 'string'
        ? props.name
        : typeof props.title === 'string'
          ? props.title
          : null,
    description: typeof props.description === 'string' ? props.description : null,
    ...props,
  };
}

const INSTANCE_RETRIEVE_BATCH_SIZE = 100;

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

async function retrieveManyWithView(
  client: CogniteClient,
  view: ViewRef,
  refs: InstanceRef[],
): Promise<Map<string, RetrievedItem>> {
  const byKey = new Map<string, RetrievedItem>();
  if (refs.length === 0) return byKey;

  const source = toDmsViewSource(view);
  const batches = chunk(refs, INSTANCE_RETRIEVE_BATCH_SIZE);

  await Promise.all(
    batches.map(async (batch) => {
      const response = await cdfTaskRunner.schedule(() =>
        client.instances.retrieve({
          items: batch.map((ref) => ({
            instanceType: 'node',
            space: ref.space,
            externalId: ref.externalId,
          })),
          sources: [{ source }],
        }),
      );

      for (const node of response.items) {
        const retrieved = retrievedItemFromNode(node, source);
        if (!retrieved) continue;
        byKey.set(instanceRefKey(retrieved.space, retrieved.externalId), retrieved);
      }
    }),
  );

  return byKey;
}

type RetrievedFileNode = {
  item: RetrievedItem;
  categoryRef: InstanceDirectRef | null;
};

async function retrieveManyFiles(
  client: CogniteClient,
  refs: InstanceRef[],
): Promise<Map<string, RetrievedFileNode>> {
  const byKey = new Map<string, RetrievedFileNode>();
  if (refs.length === 0) return byKey;

  const sources = [
    { source: toDmsViewSource(FILE_VIEW) },
    { source: toDmsViewSource(COGNITE_FILE_VIEW) },
  ];
  const batches = chunk(refs, INSTANCE_RETRIEVE_BATCH_SIZE);

  await Promise.all(
    batches.map(async (batch) => {
      const response = await cdfTaskRunner.schedule(() =>
        client.instances.retrieve({
          items: batch.map((ref) => ({
            instanceType: 'node',
            space: ref.space,
            externalId: ref.externalId,
          })),
          sources,
        }),
      );

      for (const node of response.items) {
        const retrieved = retrievedItemFromNode(node, FILE_VIEW);
        if (!retrieved) continue;
        byKey.set(instanceRefKey(retrieved.space, retrieved.externalId), {
          item: retrieved,
          categoryRef: extractFileCategoryRef(node.properties),
        });
      }
    }),
  );

  return byKey;
}

function formatTimestamp(value: unknown): string | undefined {
  if (typeof value === 'string' && value.trim()) return value;
  if (typeof value === 'number' && Number.isFinite(value)) {
    return new Date(value).toISOString();
  }
  return undefined;
}

function toEnrichedInstance(item: RetrievedItem, fallback: InstanceRef): EnrichedInstance {
  const { externalId, space, name, description, ...rest } = item;
  const linkedAssetRefs = extractLinkedAssetRefs(rest);
  const properties: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(rest)) {
    if (isDisplayableProperty(value)) {
      properties[key] = value;
    }
  }

  const sourceCreatedTime =
    formatTimestamp(rest.sourceCreatedTime) ??
    formatTimestamp(rest.startTime) ??
    formatTimestamp(rest.scheduledStartTime);

  return {
    space,
    externalId,
    name: name ?? fallback.name ?? externalId,
    description: description ?? fallback.description ?? undefined,
    properties,
    ...(linkedAssetRefs.length > 0 ? { linkedAssetRefs } : {}),
    ...(sourceCreatedTime ? { sourceCreatedTime } : {}),
  };
}

export async function fetchInstanceDetails(
  client: CogniteClient,
  refs: InstanceRef[],
  kind: InstanceKind,
): Promise<EnrichedInstance[]> {
  if (refs.length === 0) return [];

  const validRefs: InstanceRef[] = [];
  for (const ref of refs) {
    if (!ref.space.trim()) {
      console.warn(
        `[fetchInstanceDetails] skipping retrieve for ${ref.externalId}: missing instance space`,
      );
      continue;
    }
    validRefs.push(ref);
  }

  if (kind === 'file') {
    const retrievedByKey = await retrieveManyFiles(client, validRefs);
    const results: EnrichedInstance[] = [];
    const categoryRefByInstanceKey = new Map<string, InstanceDirectRef>();

    for (const ref of refs) {
      if (!ref.space.trim()) continue;
      const retrieved = retrievedByKey.get(instanceRefKey(ref.space, ref.externalId));
      if (!retrieved) continue;
      const enriched = toEnrichedInstance(retrieved.item, ref);
      results.push(enriched);
      if (retrieved.categoryRef) {
        categoryRefByInstanceKey.set(
          instanceRefKey(ref.space, ref.externalId),
          retrieved.categoryRef,
        );
      }
    }

    return enrichInstancesWithFileCategories(client, results, categoryRefByInstanceKey);
  }

  const retrievedByKey = await retrieveManyWithView(
    client,
    resolveViewForInstanceKind(kind),
    validRefs,
  );
  const results: EnrichedInstance[] = [];
  for (const ref of refs) {
    if (!ref.space.trim()) continue;
    const item = retrievedByKey.get(instanceRefKey(ref.space, ref.externalId));
    if (!item) continue;
    results.push(toEnrichedInstance(item, ref));
  }

  return results;
}

export async function retrieveInstanceByIds(
  client: CogniteClient,
  kind: InstanceKind,
  space: string,
  externalId: string,
): Promise<EnrichedInstance | null> {
  const results = await fetchInstanceDetails(client, [{ space, externalId }], kind);
  return results[0] ?? null;
}

export function enrichedToInstanceRef(instance: EnrichedInstance): InstanceRef {
  return {
    space: instance.space,
    externalId: instance.externalId,
    ...(instance.name ? { name: instance.name } : {}),
    ...(instance.description ? { description: instance.description } : {}),
    ...(instance.fileCategory ? { fileCategory: instance.fileCategory } : {}),
  };
}
