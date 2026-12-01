import { describe, expect, it } from 'vitest';

import {
  buildEvidenceRetrievalPrompt,
  parseEvidenceAgentPayload,
} from './evidenceRetrievalAgent';

describe('evidenceRetrievalAgent', () => {
  it('builds a structured retrieval prompt', () => {
    const prompt = buildEvidenceRetrievalPrompt({
      assetSpace: 'cdf_cdm',
      assetExternalId: 'pump-001',
      problemDescription: 'High vibration',
    });

    expect(prompt).toContain('cdf_cdm');
    expect(prompt).toContain('pump-001');
    expect(prompt).toContain('High vibration');
    expect(prompt).toContain('notifications');
    expect(prompt).toContain('work_orders');
    expect(prompt).toContain('related_entities');
  });

  it('parses agent JSON payload into evidence refs', () => {
    const parsed = parseEvidenceAgentPayload({
      files: [{ space: 's1', externalId: 'f1', name: 'Manual' }],
      time_series: [{ space: 's1', externalId: 'ts1', name: 'Vibration' }],
      notifications: [{ space: 's1', externalId: 'n1' }],
      work_orders: [{ space: 's1', externalId: 'wo1' }],
      related_assets: [{ space: 's1', externalId: 'eq1', type: 'equipment' }],
    });

    expect(parsed.files).toHaveLength(1);
    expect(parsed.timeSeries).toHaveLength(1);
    expect(parsed.notifications).toHaveLength(1);
    expect(parsed.workOrders).toHaveLength(1);
    expect(parsed.assets[0]?.type).toBe('equipment');
  });

  it('deduplicates instance refs by space and externalId', () => {
    const parsed = parseEvidenceAgentPayload({
      files: [
        { space: 's1', externalId: 'f1' },
        { space: 's1', externalId: 'f1' },
      ],
    });

    expect(parsed.files).toHaveLength(1);
  });
});
