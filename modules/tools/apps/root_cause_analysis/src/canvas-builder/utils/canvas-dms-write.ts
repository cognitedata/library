/**
 * Adapters between canvas-builder payloads and Cognite SDK instances API types.
 */

import type { CogniteClient, NodeOrEdge } from '@cognite/sdk';

import type { createCanvasEdge, createCanvasNode } from './canvas-helpers';

export type CanvasDmsItemNode = NonNullable<
  ReturnType<typeof createCanvasNode>
>;
export type CanvasDmsEdge = ReturnType<typeof createCanvasEdge>;
export type CanvasDmsInstance = CanvasDmsItemNode | CanvasDmsEdge;

export type CanvasDmsInstanceRef = {
  instanceType: 'node' | 'edge';
  space: string;
  externalId: string;
};

type InstancesDeleteRequest =
  Parameters<CogniteClient['instances']['delete']>[0];

/** Map canvas write payloads to the SDK instances.upsert items shape. */
export function toUpsertItems(items: CanvasDmsInstance[]): NodeOrEdge[] {
  return items as NodeOrEdge[];
}

/** Map instance refs to the SDK instances.delete request shape. */
export function toDeleteItems(
  items: CanvasDmsInstanceRef[],
): InstancesDeleteRequest {
  return items as InstancesDeleteRequest;
}
