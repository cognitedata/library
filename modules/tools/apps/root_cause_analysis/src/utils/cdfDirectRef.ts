export interface InstanceDirectRef {
  space: string;
  externalId: string;
}

/**
 * Normalize a CDF direct-relation property value to space + externalId.
 */
export function parseInstanceDirectRef(value: unknown): InstanceDirectRef | null {
  if (value == null) return null;

  if (typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    const space =
      (typeof obj.space === 'string' && obj.space) ||
      (typeof obj.instanceSpace === 'string' && obj.instanceSpace) ||
      null;
    const externalId =
      (typeof obj.externalId === 'string' && obj.externalId.trim()) ||
      (typeof obj.external_id === 'string' && obj.external_id.trim()) ||
      null;
    if (space && externalId) {
      return { space, externalId };
    }

    const nested = obj.instanceId ?? obj.instance_id;
    if (nested != null) {
      return parseInstanceDirectRef(nested);
    }
  }

  return null;
}
