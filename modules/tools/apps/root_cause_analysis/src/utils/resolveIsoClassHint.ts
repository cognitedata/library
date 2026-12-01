import type { AssetSummary, ResolvedAsset } from '@/types/asset';

const ISO_CLASS_PROPERTY_KEYS = ['classDescription', 'equipClass'] as const;

export function resolveIsoClassHint(
  asset: ResolvedAsset,
  selectedAsset: AssetSummary | null,
): string | undefined {
  for (const key of ISO_CLASS_PROPERTY_KEYS) {
    const value = asset.properties[key];
    if (typeof value === 'string' && value.trim().length > 0) {
      return value;
    }
  }

  if (asset.description.trim().length > 0) return asset.description;
  if (asset.name.trim().length > 0) return asset.name;
  if (selectedAsset?.description?.trim()) return selectedAsset.description;
  if (selectedAsset?.name.trim()) return selectedAsset.name;

  return undefined;
}
