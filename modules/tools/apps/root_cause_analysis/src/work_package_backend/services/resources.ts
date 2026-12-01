/**
 * Asset Resources Service
 * Fetch files, time series, and other resources linked to an asset
 */

import type { CogniteClient, NodeOrEdge } from '@cognite/sdk';


import { getResourceConfigs, viewIdToSource } from '../config';
import type { ResourceInstance } from '../types';
import { mapNodeToResourceInstance, toCdfNode } from '../utils/cdf-helpers';

import { cdfTaskRunner } from '@/shared/utils/semaphore';

/**
 * Get resources of a specific type linked to an asset.
 */
async function getAssetResourcesGeneric(
  client: CogniteClient,
  assetExternalId: string,
  assetSpace: string,
  resourceType: string,
): Promise<ResourceInstance[]> {
  try {
    const resourceConfigs = getResourceConfigs();
    const config = resourceConfigs[resourceType];

    if (!config) {
      console.error(`Unknown resource type: ${resourceType}`);
      return [];
    }

    const viewId = config.viewId;
    const assetRef = { space: assetSpace, externalId: assetExternalId };

    const filter = config.assetRelationIsArray
      ? {
          containsAny: {
            property: [
              viewId.space,
              `${viewId.externalId}/${viewId.version}`,
              config.assetRelationProperty,
            ],
            values: [assetRef],
          },
        }
      : {
          equals: {
            property: [
              viewId.space,
              `${viewId.externalId}/${viewId.version}`,
              config.assetRelationProperty,
            ],
            value: assetRef,
          },
        };

    const response = await cdfTaskRunner.schedule(() =>
      client.instances.list({
        instanceType: 'node',
        sources: [viewIdToSource(viewId)],
        filter,
        limit: 1000,
      }),
    );

    const items = response.items || [];

    return items
      .map((item: NodeOrEdge) => {
        const node = toCdfNode(item);
        if (!node) return null;
        return mapNodeToResourceInstance(node, viewId);
      })
      .filter((item: ResourceInstance | null): item is ResourceInstance => item !== null);
  } catch (error) {
    console.error(
      `Error getting ${resourceType} for asset ${assetExternalId}:`,
      error,
    );
    return [];
  }
}

/**
 * Get all resource types for an asset in one call.
 */
export async function getAllAssetResources(
  client: CogniteClient,
  assetExternalId: string,
  assetSpace: string,
): Promise<Record<string, ResourceInstance[]>> {
  const resourceConfigs = getResourceConfigs();
  const results: Record<string, ResourceInstance[]> = {};

  for (const typeKey of Object.keys(resourceConfigs)) {
    results[typeKey] = await getAssetResourcesGeneric(
      client,
      assetExternalId,
      assetSpace,
      typeKey,
    );
  }

  return results;
}
