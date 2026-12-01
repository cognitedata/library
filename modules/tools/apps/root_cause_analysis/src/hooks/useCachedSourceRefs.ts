import type { EnrichedInstance } from '@/services/fetchInstanceDetails';
import type { EnrichedRelatedAsset } from '@/services/relatedAssets';

/** Enriched data-retrieval cache shape used by canvas catalog builder. */
export type CachedSourceRefs = {
  assets: EnrichedRelatedAsset[];
  timeSeries: EnrichedInstance[];
  files: EnrichedInstance[];
  workOrders: EnrichedInstance[];
  notifications: EnrichedInstance[];
  incidents: EnrichedInstance[];
  limsSamplePoints: EnrichedInstance[];
  limsResults: EnrichedInstance[];
  limitsMap: Record<string, unknown>;
};
