/** Stable cache key for investigation state keyed by CogniteAsset. */
export function assetCacheKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}
