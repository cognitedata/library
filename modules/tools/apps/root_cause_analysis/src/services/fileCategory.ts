/**
 * Resolve CogniteFileCategory metadata for enriched file instances.
 */

import type { CogniteClient } from '@cognite/sdk';

import { FILE_CATEGORY_VIEW } from '@/services/cdfViews';
import type { EnrichedInstance } from '@/services/fetchInstanceDetails';
import { toDmsViewSource } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';
import { parseInstanceDirectRef } from '@/utils/cdfDirectRef';

/** File category metadata for canvas grouping. */
export interface FileCategoryInfo {
  space: string;
  externalId: string;
  code?: string;
  name?: string;
}

/** Synthetic category for incident investigation attachments (unused in v1). */
export const INCIDENT_ATTACHMENT_FILE_CATEGORY: FileCategoryInfo = {
  space: '__app__',
  externalId: 'incident-attachment',
  name: 'Incident Attachment',
};

function instanceRefKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

const CATEGORY_RETRIEVE_BATCH_SIZE = 100;

type NodeProperties = Record<string, Record<string, Record<string, unknown>>>;

function chunk<T>(items: T[], size: number): T[][] {
  const batches: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }
  return batches;
}

/** Merge scalar props from every view block on a DMS node (matches Python retrieval). */
export function mergeNodeViewProperties(
  properties: NodeProperties | undefined,
): Record<string, unknown> {
  const merged: Record<string, unknown> = {};
  if (!properties) return merged;

  for (const spaceBlock of Object.values(properties)) {
    if (!spaceBlock || typeof spaceBlock !== 'object') continue;
    for (const viewProps of Object.values(spaceBlock)) {
      if (!viewProps || typeof viewProps !== 'object') continue;
      Object.assign(merged, viewProps);
    }
  }

  return merged;
}

export function extractFileCategoryRef(
  properties: NodeProperties | undefined,
): { space: string; externalId: string } | null {
  const merged = mergeNodeViewProperties(properties);
  return parseInstanceDirectRef(merged.category);
}

export function normalizeCategoryCode(value: unknown): string | undefined {
  if (value == null || typeof value === 'boolean') return undefined;
  if (typeof value === 'number') {
    return Number.isInteger(value) ? String(value) : String(value);
  }
  if (typeof value === 'string') {
    const text = value.trim();
    return text || undefined;
  }
  return undefined;
}

async function retrieveFileCategoriesByIds(
  client: CogniteClient,
  refs: Array<{ space: string; externalId: string }>,
): Promise<Map<string, FileCategoryInfo>> {
  const byKey = new Map<string, FileCategoryInfo>();
  if (refs.length === 0) return byKey;

  const viewKey = `${FILE_CATEGORY_VIEW.externalId}/${FILE_CATEGORY_VIEW.version}`;

  for (const batch of chunk(refs, CATEGORY_RETRIEVE_BATCH_SIZE)) {
    const response = await cdfTaskRunner.schedule(() =>
      client.instances.retrieve({
        items: batch.map((ref) => ({
          instanceType: 'node',
          space: ref.space,
          externalId: ref.externalId,
        })),
        sources: [{ source: toDmsViewSource(FILE_CATEGORY_VIEW) }],
      }),
    );

    for (const node of response.items) {
      const props =
        node.properties?.[FILE_CATEGORY_VIEW.space]?.[viewKey] ?? {};
      const code = normalizeCategoryCode(props.code);
      const name = typeof props.name === 'string' ? props.name.trim() : undefined;
      const info: FileCategoryInfo = {
        space: node.space,
        externalId: node.externalId,
        ...(code ? { code } : {}),
        ...(name ? { name } : {}),
      };
      byKey.set(instanceRefKey(node.space, node.externalId), info);
    }
  }

  return byKey;
}

/**
 * Attach resolved {@link FileCategoryInfo} to file {@link EnrichedInstance}s.
 */
export async function enrichInstancesWithFileCategories(
  client: CogniteClient,
  instances: EnrichedInstance[],
  categoryRefByInstanceKey: Map<string, { space: string; externalId: string }>,
): Promise<EnrichedInstance[]> {
  if (instances.length === 0 || categoryRefByInstanceKey.size === 0) {
    return instances;
  }

  const uniqueCategoryRefs = [
    ...new Map(
      [...categoryRefByInstanceKey.values()].map((ref) => [
        instanceRefKey(ref.space, ref.externalId),
        ref,
      ]),
    ).values(),
  ];

  const categoriesByKey = await retrieveFileCategoriesByIds(
    client,
    uniqueCategoryRefs,
  );

  return instances.map((instance) => {
    const categoryRef = categoryRefByInstanceKey.get(
      instanceRefKey(instance.space, instance.externalId),
    );
    if (!categoryRef) return instance;

    const resolved =
      categoriesByKey.get(
        instanceRefKey(categoryRef.space, categoryRef.externalId),
      ) ?? {
        space: categoryRef.space,
        externalId: categoryRef.externalId,
      };

    return { ...instance, fileCategory: resolved };
  });
}
