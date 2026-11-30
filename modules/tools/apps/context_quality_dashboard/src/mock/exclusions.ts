import type { ExclusionBucket } from '../types';

export const SYSTEM_EXCLUSION_BUCKETS: readonly ExclusionBucket[] = [
  {
    kind: 'missing-upstream-target',
    labelKey: 'exclusion.missingUpstreamTarget',
    count: 3,
    source: 'system',
  },
  {
    kind: 'invalid-ocr',
    labelKey: 'exclusion.invalidOcr',
    count: 2,
    source: 'system',
  },
  {
    kind: 'synthetic-timeseries',
    labelKey: 'exclusion.syntheticTimeseries',
    count: 1,
    source: 'system',
  },
  {
    kind: 'historical-retired',
    labelKey: 'exclusion.historicalRetired',
    count: 1,
    source: 'system',
  },
  {
    kind: 'location-centric-files',
    labelKey: 'exclusion.locationCentricFiles',
    count: 1,
    source: 'system',
  },
];
