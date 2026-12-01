import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export interface AssetSummary extends InstanceDirectRef {
  name: string;
  description?: string;
  sourceId?: string;
}

export interface ResolvedAsset extends AssetSummary {
  description: string;
  properties: Record<string, unknown>;
}
