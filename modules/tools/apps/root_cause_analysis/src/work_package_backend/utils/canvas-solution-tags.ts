/**
 * Industrial Canvas solution tags (Fusion canvas picker filter buttons).
 */

import type { CogniteClient } from '@cognite/sdk';


import { viewIdToSource } from '../config';

import type { ViewRef } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';
import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export const SOLUTION_TAG_VIEW: ViewRef = {
  type: 'view',
  space: 'cdf_apps_shared',
  externalId: 'CogniteSolutionTag',
  version: 'v1',
};

export const RCA_SOLUTION_TAG = {
  instanceSpace: 'SolutionTagsInstanceSpace',
  externalId: 'rca-troubleshooting-rca',
  name: 'RCA',
} as const;

export type SolutionTagInstanceRef = InstanceDirectRef;

export function rcaSolutionTagInstanceRef(): SolutionTagInstanceRef {
  return {
    externalId: RCA_SOLUTION_TAG.externalId,
    space: RCA_SOLUTION_TAG.instanceSpace,
  };
}

export async function ensureRcaSolutionTag(client: CogniteClient): Promise<void> {
  await cdfTaskRunner.schedule(() =>
    client.instances.upsert({
      items: [
        {
          instanceType: 'node',
          space: RCA_SOLUTION_TAG.instanceSpace,
          externalId: RCA_SOLUTION_TAG.externalId,
          sources: [
            {
              ...viewIdToSource(SOLUTION_TAG_VIEW),
              properties: { name: RCA_SOLUTION_TAG.name },
            },
          ],
        },
      ],
    }),
  );
}

export function readSolutionTagsFromRootProperties(
  properties: Record<string, unknown>,
): SolutionTagInstanceRef[] | undefined {
  const raw = properties.solutionTags;
  if (!Array.isArray(raw)) return undefined;

  const tags: SolutionTagInstanceRef[] = [];
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue;
    const record = item as Record<string, unknown>;
    const space = typeof record.space === 'string' ? record.space : '';
    const externalId =
      (typeof record.externalId === 'string' ? record.externalId : null) ??
      (typeof record.external_id === 'string' ? record.external_id : null);
    if (space && externalId) {
      tags.push({ space, externalId });
    }
  }
  return tags.length > 0 ? tags : undefined;
}
