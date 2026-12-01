import { describe, expect, it } from 'vitest';

import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { curateEvidence, EMPTY_REMOVED_EVIDENCE } from '@/utils/curateEvidence';

describe('curateEvidence', () => {
  it('filters removed files and time series', () => {
    const evidence = {
      files: [{ space: 's', externalId: 'f1', name: 'File 1' }],
      timeSeries: [{ space: 's', externalId: 'ts1', name: 'TS 1' }],
      workOrders: [],
      notifications: [],
      assets: [],
    };

    const curated = curateEvidence(evidence, {
      ...EMPTY_REMOVED_EVIDENCE,
      files: ['s:f1'],
    });

    expect(curated.files).toHaveLength(0);
    expect(curated.timeSeries).toHaveLength(1);
  });
});

describe('createEmptyParsedEvidence', () => {
  it('returns empty lists', () => {
    const empty = createEmptyParsedEvidence();
    expect(empty.files).toEqual([]);
    expect(empty.timeSeries).toEqual([]);
    expect(empty.workOrders).toEqual([]);
    expect(empty.notifications).toEqual([]);
    expect(empty.assets).toEqual([]);
  });
});
