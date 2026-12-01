import type { CogniteClient, FilterDefinition } from '@cognite/sdk';

import type { CdfViewDefinition } from '@/services/cdfViews';
import { getViewPropertyKey, toDmsViewSource } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

export interface CdfListNode {
  externalId: string;
  space: string;
  instanceType: 'node' | 'edge';
  properties?: Record<string, Record<string, Record<string, unknown>>>;
}

function nodeExternalIdPrefixFilter(query: string): FilterDefinition {
  return { prefix: { property: ['node', 'externalId'], value: query } };
}

function viewPropertyPrefixFilter(
  viewSpace: string,
  viewKey: string,
  property: string,
  query: string,
): FilterDefinition {
  return { prefix: { property: [viewSpace, viewKey, property], value: query } };
}

function nodeExternalIdEqualsFilter(externalId: string): FilterDefinition {
  return { equals: { property: ['node', 'externalId'], value: externalId } };
}

async function listViewNodes(
  client: CogniteClient,
  view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>,
  options: { filter?: FilterDefinition; limit?: number },
): Promise<CdfListNode[]> {
  const response = await cdfTaskRunner.schedule(() =>
    client.instances.list({
      instanceType: 'node',
      sources: [{ source: toDmsViewSource(view) }],
      filter: options.filter,
      limit: options.limit ?? 100,
    }),
  );

  return (response.items ?? []) as CdfListNode[];
}

export async function searchNodesByExternalIdPrefix(
  client: CogniteClient,
  view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>,
  query: string,
  limit: number,
): Promise<CdfListNode[]> {
  return listViewNodes(client, view, {
    filter: nodeExternalIdPrefixFilter(query),
    limit,
  });
}

export async function searchNodesByViewPropertyPrefix(
  client: CogniteClient,
  view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>,
  property: string,
  query: string,
  limit: number,
): Promise<CdfListNode[]> {
  const viewKey = getViewPropertyKey(view);
  return listViewNodes(client, view, {
    filter: viewPropertyPrefixFilter(view.space, viewKey, property, query),
    limit,
  });
}

export async function fetchNodeByExternalId(
  client: CogniteClient,
  view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>,
  externalId: string,
): Promise<CdfListNode | null> {
  const items = await listViewNodes(client, view, {
    filter: nodeExternalIdEqualsFilter(externalId),
    limit: 1,
  });
  const item = items[0];
  return item?.instanceType === 'node' ? item : null;
}

export function readViewNodeProperties(
  node: CdfListNode,
  view: Pick<CdfViewDefinition, 'type' | 'space' | 'externalId' | 'version'>,
): Record<string, unknown> {
  const viewKey = getViewPropertyKey(view);
  return node.properties?.[view.space]?.[viewKey] ?? {};
}

export function dedupeNodesByRef(nodes: CdfListNode[]): CdfListNode[] {
  const seen = new Set<string>();
  const results: CdfListNode[] = [];

  for (const node of nodes) {
    const key = `${node.space}:${node.externalId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    results.push(node);
  }

  return results;
}
