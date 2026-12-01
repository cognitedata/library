/**
 * Canvas Builder Service
 * Create, update, and validate CDF industrial canvases
 */

import type { CogniteClient } from '@cognite/sdk';

import {
  CANVAS_INSTANCE_VIEW_ID,
  CANVAS_VIEW_ID,
  getViewKey,
  viewIdToSource,
} from '../config';
import type {
  Asset,
  CanvasConfig,
  CanvasItem,
  CanvasSummary,
  ResourceInstance,
  ValidationResult,
} from '../types';
import { cdfApiFetch, parseJsonResponse } from '../utils/api-helpers';
import {
  buildFiltersContextFromPlacements,
  mergeCanvasContext,
} from '../utils/canvas-context';
import {
  toDeleteItems,
  toUpsertItems,
  type CanvasDmsInstanceRef,
} from '../utils/canvas-dms-write';
import { buildCanvasNodesAndEdges } from '../utils/canvas-helpers';
import {
  ensureRcaSolutionTag,
  rcaSolutionTagInstanceRef,
  readSolutionTagsFromRootProperties,
  type SolutionTagInstanceRef,
} from '../utils/canvas-solution-tags';
import { resolveCanvasUserId } from '../utils/canvas-user';
import { extractInstanceProperties } from '../utils/cdf-helpers';
import { nowIsoMs } from '../utils/datetime';
import { generateUuid } from '../utils/uuid';

import {
  type ColumnLayoutEntry,
  layoutItemsInColumns,
  loadExistingCanvasRects,
} from './canvas-layout';

import { cdfTaskRunner } from '@/shared/utils/semaphore';

const UPSERT_BATCH_SIZE = 1000;
const DELETE_BATCH_SIZE = 1000;

function chunk<T>(items: T[], size: number): T[][] {
  const batches: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }
  return batches;
}

function canvasViewPropertyPath(property: string): string[] {
  return [CANVAS_VIEW_ID.space, getViewKey(CANVAS_VIEW_ID), property];
}

/** Container/view externalId path used by canvas-sdk list filters (no version suffix). */
function canvasContainerPropertyPath(property: string): string[] {
  return [CANVAS_VIEW_ID.space, CANVAS_VIEW_ID.externalId, property];
}

function canvasNamePropertyPath(): string[] {
  return canvasViewPropertyPath('name');
}

/** Exclude auto-save and other historical versions (see Fusion `getHistoricalVersions`). */
function primaryCanvasRootsFilter(canvasName: string) {
  return {
    and: [
      {
        equals: {
          property: canvasNamePropertyPath(),
          value: canvasName,
        },
      },
      {
        not: {
          exists: {
            property: canvasContainerPropertyPath('sourceCanvasId'),
          },
        },
      },
    ],
  };
}

/** Prefix variant: all primary roots whose display name starts with `prefix`. */
function primaryCanvasRootsPrefixFilter(prefix: string) {
  return {
    and: [
      {
        prefix: {
          property: canvasNamePropertyPath(),
          value: prefix,
        },
      },
      {
        not: {
          exists: {
            property: canvasContainerPropertyPath('sourceCanvasId'),
          },
        },
      },
    ],
  };
}

function extractCanvasName(
  node: { properties?: unknown },
): string | undefined {
  const props = extractInstanceProperties(node, CANVAS_VIEW_ID);
  const name = props.name;
  return typeof name === 'string' ? name : undefined;
}

interface CanvasRootNodeOptions {
  visibility?: unknown;
  createdBy?: unknown;
  context?: unknown[];
  solutionTags?: SolutionTagInstanceRef[];
}

function buildCanvasRootNode(
  config: CanvasConfig,
  canvasId: string,
  name: string,
  userId: string,
  timestamp: string,
  options?: CanvasRootNodeOptions,
) {
  return {
    instanceType: 'node' as const,
    space: config.canvasSpaceInstance,
    externalId: canvasId,
    sources: [
      {
        source: {
          type: 'container' as const,
          space: config.canvasSpaceCanvas,
          externalId: config.canvasContainerCanvas,
        },
        properties: {
          name,
          visibility: options?.visibility ?? 'public',
          updatedAt: timestamp,
          createdBy: options?.createdBy ?? userId,
          updatedBy: userId,
          ...(options?.context !== undefined ? { context: options.context } : {}),
          ...(options?.solutionTags !== undefined
            ? { solutionTags: options.solutionTags }
            : {}),
        },
      },
    ],
  };
}

async function buildRcaCanvasRootNode(
  client: CogniteClient,
  config: CanvasConfig,
  canvasId: string,
  name: string,
  context: unknown[],
  existing?: Record<string, unknown>,
) {
  await ensureRcaSolutionTag(client);
  const userId = await resolveCanvasUserId(client);

  return buildCanvasRootNode(
    config,
    canvasId,
    name.trim(),
    userId,
    nowIsoMs(),
    {
      ...(existing
        ? {
            visibility: existing.visibility,
            createdBy: existing.createdBy,
          }
        : {}),
      context,
      solutionTags:
        (existing ? readSolutionTagsFromRootProperties(existing) : undefined) ??
        [rcaSolutionTagInstanceRef()],
    },
  );
}

async function loadCanvasRootProperties(
  client: CogniteClient,
  canvasId: string,
): Promise<Record<string, unknown> | null> {
  const response = await cdfTaskRunner.schedule(() =>
    client.instances.list({
      instanceType: 'node',
      sources: [viewIdToSource(CANVAS_VIEW_ID)],
      filter: {
        equals: {
          property: ['node', 'externalId'],
          value: canvasId,
        },
      },
      limit: 1,
    }),
  );

  const item = response.items?.[0];
  if (!item) return null;
  return extractInstanceProperties(item, CANVAS_VIEW_ID);
}

async function upsertCanvasRootContext(
  client: CogniteClient,
  config: CanvasConfig,
  canvasId: string,
  context: unknown[],
): Promise<void> {
  const existing = await loadCanvasRootProperties(client, canvasId);
  if (!existing) {
    throw new Error(`Canvas not found: ${canvasId}`);
  }

  const name = typeof existing.name === 'string' ? existing.name : '';
  const canvasNode = await buildRcaCanvasRootNode(
    client,
    config,
    canvasId,
    name,
    context,
    existing,
  );

  await cdfTaskRunner.schedule(() =>
    client.instances.upsert({
      items: toUpsertItems([canvasNode]),
    }),
  );
}

async function listCanvasChildInstances(
  client: CogniteClient,
  canvasId: string,
  instanceType: 'node' | 'edge',
): Promise<CanvasDmsInstanceRef[]> {
  const matches: CanvasDmsInstanceRef[] = [];
  let cursor: string | undefined;

  do {
    const response = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType,
        filter: {
          prefix: {
            property: [instanceType, 'externalId'],
            value: `${canvasId}_`,
          },
        },
        limit: 1000,
        cursor,
      }),
    );

    for (const item of response.items ?? []) {
      if (item.externalId && item.space) {
        matches.push({ instanceType, space: item.space, externalId: item.externalId });
      }
    }
    cursor = response.nextCursor;
  } while (cursor);

  return matches;
}

async function deleteInstancesInBatches(
  client: CogniteClient,
  instances: CanvasDmsInstanceRef[],
): Promise<void> {
  for (const batch of chunk(instances, DELETE_BATCH_SIZE)) {
    if (batch.length === 0) continue;
    await cdfTaskRunner.schedule(() =>
      client.instances.delete(toDeleteItems(batch)),
    );
  }
}

/**
 * Create a new canvas from a list of items.
 */
async function createCanvasFromItems(
  client: CogniteClient,
  config: CanvasConfig,
  name: string,
  items: CanvasItem[],
): Promise<string> {
  const canvasId = generateUuid();

  const { nodes: itemNodes, edges, placements } = buildCanvasNodesAndEdges(
    items,
    canvasId,
    config,
  );

  const context = mergeCanvasContext(
    undefined,
    buildFiltersContextFromPlacements(placements),
  );

  const canvasNode = await buildRcaCanvasRootNode(
    client,
    config,
    canvasId,
    name,
    context,
  );

  const nodes = [canvasNode, ...itemNodes];

  for (const batch of chunk([...nodes, ...edges], UPSERT_BATCH_SIZE)) {
    await cdfTaskRunner.schedule(() =>
      client.instances.upsert({
        items: toUpsertItems(batch),
      }),
    );
  }

  return canvasId;
}

/**
 * Find primary industrial canvas root nodes with an exact display name (trimmed).
 * Excludes auto-save and other version copies linked via `sourceCanvasId`.
 */
export async function findCanvasesByName(
  client: CogniteClient,
  canvasName: string,
): Promise<CanvasSummary[]> {
  const trimmed = canvasName.trim();
  if (!trimmed) return [];

  const matches: CanvasSummary[] = [];
  let cursor: string | undefined;

  do {
    const response = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        sources: [viewIdToSource(CANVAS_VIEW_ID)],
        filter: primaryCanvasRootsFilter(trimmed),
        limit: 1000,
        cursor,
      }),
    );

    for (const item of response.items ?? []) {
      const name = extractCanvasName(item);
      if (
        item.externalId &&
        item.space &&
        name?.trim() === trimmed
      ) {
        matches.push({
          externalId: item.externalId,
          space: item.space,
          name: name.trim(),
        });
      }
    }
    cursor = response.nextCursor;
  } while (cursor);

  return matches;
}

/**
 * Find primary industrial canvas root nodes whose display name starts with
 * `namePrefix` (trimmed). Excludes auto-save and other version copies linked
 * via `sourceCanvasId`.
 *
 * Single paginated query intended for conflict detection + unique-name
 * selection: one prefix fetch replaces N exact-match `findCanvasesByName`
 * calls. Callers filter the result in memory (exact match vs `base (n)`).
 */
export async function findCanvasesByNamePrefix(
  client: CogniteClient,
  namePrefix: string,
): Promise<CanvasSummary[]> {
  const trimmed = namePrefix.trim();
  if (!trimmed) return [];

  const matches: CanvasSummary[] = [];
  let cursor: string | undefined;

  do {
    const response = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        sources: [viewIdToSource(CANVAS_VIEW_ID)],
        filter: primaryCanvasRootsPrefixFilter(trimmed),
        limit: 1000,
        cursor,
      }),
    );

    for (const item of response.items ?? []) {
      const name = extractCanvasName(item);
      if (
        item.externalId &&
        item.space &&
        name?.trim().startsWith(trimmed)
      ) {
        matches.push({
          externalId: item.externalId,
          space: item.space,
          name: name.trim(),
        });
      }
    }
    cursor = response.nextCursor;
  } while (cursor);

  return matches;
}

/**
 * Pure unique-name selection over already-fetched canvas names.
 * Returns `base` when unused, otherwise the first free `base (n)` for n >= 2.
 * Names that merely share the prefix (e.g. `base Station`) never block.
 */
export function selectUniqueCanvasName(
  takenNames: readonly string[],
  baseName: string,
): string {
  const trimmed = baseName.trim();
  if (!trimmed) {
    throw new Error('Canvas name cannot be empty');
  }

  const taken = new Set(
    takenNames.map((name) => name.trim()).filter((name) => name.length > 0),
  );

  if (!taken.has(trimmed)) {
    return trimmed;
  }

  for (let n = 2; n < 1000; n++) {
    const candidate = `${trimmed} (${n})`;
    if (!taken.has(candidate)) {
      return candidate;
    }
  }

  throw new Error('Could not find unique canvas name');
}

/**
 * Return a unique canvas display name by appending " (2)", " (3)", etc.
 * Single prefix fetch + in-memory selection (no per-candidate queries).
 */
export async function uniqueCanvasName(
  client: CogniteClient,
  baseName: string,
  preFetchedCandidates?: CanvasSummary[],
): Promise<string> {
  const trimmed = baseName.trim();
  if (!trimmed) {
    throw new Error('Canvas name cannot be empty');
  }

  const candidates =
    preFetchedCandidates ?? (await findCanvasesByNamePrefix(client, trimmed));
  return selectUniqueCanvasName(
    candidates.map((candidate) => candidate.name),
    trimmed,
  );
}

/**
 * Create an empty industrial canvas (root node only).
 */
export async function createEmptyCanvas(
  client: CogniteClient,
  config: CanvasConfig,
  name: string,
): Promise<string> {
  return createCanvasFromItems(client, config, name, []);
}

/**
 * Clear all child nodes/edges and refresh the root canvas metadata.
 */
export async function resetCanvasShell(
  client: CogniteClient,
  config: CanvasConfig,
  canvasId: string,
  name: string,
): Promise<void> {
  const trimmedName = name.trim();
  if (!trimmedName) {
    throw new Error('Canvas name cannot be empty');
  }

  const childNodes = await listCanvasChildInstances(client, canvasId, 'node');
  const childEdges = await listCanvasChildInstances(client, canvasId, 'edge');

  await deleteInstancesInBatches(client, [...childEdges, ...childNodes]);

  const canvasNode = await buildRcaCanvasRootNode(
    client,
    config,
    canvasId,
    trimmedName,
    [],
  );

  await cdfTaskRunner.schedule(() =>
    client.instances.upsert({
      items: toUpsertItems([canvasNode]),
    }),
  );
}

/**
 * Build a Fusion deep link for a canvas, resolving cluster and organization from CDF.
 */
export async function resolveCanvasFusionLink(
  client: CogniteClient,
  project: string,
  canvasId: string,
): Promise<string> {
  let cluster: string;
  try {
    cluster = extractClusterFromUrl(client.getBaseUrl());
  } catch {
    cluster = 'westeurope-1';
  }

  let organization = 'cognite';
  try {
    const projectUrl = `${client.getBaseUrl()}/api/v1/projects/${project}`;
    const response = await cdfApiFetch(client, projectUrl, { method: 'GET' });
    if (response.ok) {
      const data = await parseJsonResponse<{ organization?: string }>(response);
      organization = data.organization ?? organization;
    }
  } catch {
    // Use default organization
  }

  return generateCanvasLink(canvasId, project, cluster, organization);
}

/**
 * Append layout-placed items to an existing canvas.
 */
export async function appendCanvasItems(
  client: CogniteClient,
  config: CanvasConfig,
  canvasId: string,
  entries: ColumnLayoutEntry[],
): Promise<number> {
  if (entries.length === 0) {
    return 0;
  }

  const existingRects = await loadExistingCanvasRects(client, canvasId);
  const items = layoutItemsInColumns(entries, existingRects);
  const { nodes, edges, placements } = buildCanvasNodesAndEdges(
    items,
    canvasId,
    config,
  );

  for (const batch of chunk([...nodes, ...edges], UPSERT_BATCH_SIZE)) {
    await cdfTaskRunner.schedule(() =>
      client.instances.upsert({
        items: toUpsertItems(batch),
      }),
    );
  }

  const root = await loadCanvasRootProperties(client, canvasId);
  const context = mergeCanvasContext(
    Array.isArray(root?.context) ? root.context : undefined,
    buildFiltersContextFromPlacements(placements),
  );
  await upsertCanvasRootContext(client, config, canvasId, context);

  return items.length;
}

/**
 * Append canvas items that already have absolute x/y positions.
 */
export async function appendPlacedCanvasItems(
  client: CogniteClient,
  config: CanvasConfig,
  canvasId: string,
  items: CanvasItem[],
): Promise<{ nodesWritten: number; itemsRequested: number }> {
  if (items.length === 0) {
    return { nodesWritten: 0, itemsRequested: 0 };
  }

  const { nodes, edges, placements } = buildCanvasNodesAndEdges(
    items,
    canvasId,
    config,
  );

  for (const batch of chunk([...nodes, ...edges], UPSERT_BATCH_SIZE)) {
    await cdfTaskRunner.schedule(() =>
      client.instances.upsert({
        items: toUpsertItems(batch),
      }),
    );
  }

  const root = await loadCanvasRootProperties(client, canvasId);
  const context = mergeCanvasContext(
    Array.isArray(root?.context) ? root.context : undefined,
    buildFiltersContextFromPlacements(placements),
  );
  await upsertCanvasRootContext(client, config, canvasId, context);

  return { nodesWritten: nodes.length, itemsRequested: items.length };
}

/**
 * Build canvas items by placing all resources on a blank canvas in a grid layout.
 * No template required - each resource gets its own tile.
 */
function buildCanvasItemsFromResources(
  resources: Record<string, ResourceInstance[]>,
  asset: Asset,
  config: CanvasConfig,
): CanvasItem[] {
  const items: CanvasItem[] = [];

  const TILE_WIDTH = 600;
  const TILE_HEIGHT = 400;
  const GAP = 40;
  const COLS = 4;

  let index = 0;
  const tilePosition = () => {
    const col = index % COLS;
    const row = Math.floor(index / COLS);
    const x = col * (TILE_WIDTH + GAP);
    const y = row * (TILE_HEIGHT + GAP);
    index++;
    return { x, y };
  };

  const assetPos = tilePosition();
  items.push({
    type: 'fdmInstance',
    containerId: config.canvasInstanceContainerId,
    instanceExternalId: asset.assetExternalId,
    instanceSpace: asset.space,
    viewExternalId: config.assetView.externalId,
    viewSpace: config.assetView.space,
    viewVersion: config.assetView.version,
    label: asset.assetName || asset.assetExternalId,
    properties: {},
    ...assetPos,
    width: TILE_WIDTH,
    height: TILE_HEIGHT,
    maxWidth: 600,
    maxHeight: 600,
  });

  for (const [resourceType, instances] of Object.entries(resources)) {
    const viewId = config.resourceViews[resourceType];
    if (!viewId) continue;

    for (const inst of instances) {
      const pos = tilePosition();
      items.push({
        type: 'fdmInstance',
        containerId: config.canvasInstanceContainerId,
        instanceExternalId: inst.externalId,
        instanceSpace: inst.space,
        viewExternalId: viewId.externalId,
        viewSpace: viewId.space,
        viewVersion: viewId.version,
        label: inst.name || inst.externalId,
        properties: {},
        ...pos,
        width: TILE_WIDTH,
        height: TILE_HEIGHT,
        maxWidth: 600,
        maxHeight: 600,
      });
    }
  }

  return items;
}

/**
 * Create a new canvas from resources placed directly (no template).
 */
export async function createCanvasFromResources(
  client: CogniteClient,
  config: CanvasConfig,
  canvasName: string,
  resources: Record<string, ResourceInstance[]>,
  asset: Asset,
): Promise<string> {
  const items = buildCanvasItemsFromResources(resources, asset, config);

  if (!items.length) {
    throw new Error('No resources found to place on canvas.');
  }

  return createCanvasFromItems(client, config, canvasName, items);
}

/**
 * Validate that a canvas was created correctly.
 */
export async function validateCanvasCreation(
  client: CogniteClient,
  _config: CanvasConfig,
  canvasId: string,
  expectedItemsCount: number,
): Promise<ValidationResult> {
  try {
    const canvasResponse = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        sources: [viewIdToSource(CANVAS_VIEW_ID)],
        filter: {
          equals: {
            property: ['node', 'externalId'],
            value: canvasId,
          },
        },
        limit: 1,
      }),
    );

    const canvasExists = (canvasResponse.items?.length || 0) > 0;

    const itemsResponse = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        sources: [viewIdToSource(CANVAS_INSTANCE_VIEW_ID)],
        filter: {
          prefix: {
            property: ['node', 'externalId'],
            value: `${canvasId}_`,
          },
        },
        limit: 1000,
      }),
    );

    const itemsCount = itemsResponse.items?.length || 0;

    const result: ValidationResult = {
      success: canvasExists && itemsCount === expectedItemsCount,
      canvasExists,
      itemsCount,
      expectedItemsCount,
      itemsMatchExpected: itemsCount === expectedItemsCount,
      canvasId,
      errors: [],
    };

    if (!canvasExists) {
      result.errors.push('Canvas node not found');
    }

    if (!result.itemsMatchExpected && expectedItemsCount >= 0) {
      result.errors.push(
        `Item count mismatch: expected ${expectedItemsCount}, found ${itemsCount}`,
      );
    }

    return result;
  } catch (error) {
    const errorMessage = error instanceof Error ? error.message : String(error);
    return {
      success: false,
      canvasExists: false,
      itemsCount: 0,
      expectedItemsCount,
      itemsMatchExpected: false,
      canvasId,
      errors: [`Validation error: ${errorMessage}`],
    };
  }
}

/**
 * Generate a Fusion link to the canvas.
 */
export function generateCanvasLink(
  canvasId: string,
  project: string,
  cluster: string,
  organization: string,
  workspace = 'industrial-tools',
): string {
  const host = `${organization}.fusion.cognite.com`;
  return `https://${host}/${project}/industrial-canvas/canvas?canvasId=${canvasId}&cluster=${cluster}.cognitedata.com&workspace=${workspace}`;
}

/**
 * Extract the cluster name from a CDF base URL.
 */
export function extractClusterFromUrl(baseUrl: string): string {
  return baseUrl.replace('https://', '').replace('.cognitedata.com', '');
}
