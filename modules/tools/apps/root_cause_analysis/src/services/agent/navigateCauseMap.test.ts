import { describe, expect, it, beforeEach } from 'vitest';

import { handleNavigateCauseMap } from '@/services/agent/navigateCauseMap';
import { getCauseMapSnapshot, resetCauseMap } from '@/stores/causeMapStore';

beforeEach(() => {
  resetCauseMap();
});

describe('handleNavigateCauseMap', () => {
  it('rejects calls without evaluations or selected_key', () => {
    const result = handleNavigateCauseMap({
      level_name: 'Equipment Class',
      parent_path: [],
      evaluations: [],
      selected_key: '',
    });

    expect(result.ok).toBe(false);
    expect(result.text).toContain('evaluations');
  });

  it('pushes a level and returns next-level guidance for pumps', () => {
    const result = handleNavigateCauseMap({
      level_name: 'Equipment Class',
      parent_path: [],
      selected_key: 'cause_map_PU',
      evaluations: [
        {
          key: 'cause_map_PU',
          label: 'Pumps',
          relevant: true,
          reason: 'Asset is a centrifugal pump',
        },
        {
          key: 'cause_map_HE',
          label: 'Heat Exchangers',
          relevant: false,
          reason: 'Not a heat exchanger',
        },
      ],
    });

    expect(result.ok).toBe(true);
    expect(result.text).toContain('cause_map_PU');
    expect(getCauseMapSnapshot().levels).toHaveLength(1);
    expect(getCauseMapSnapshot().levels[0]?.selectedKey).toBe('cause_map_PU');
  });

  it('enriches evaluations with failure rates from the selected parent node', () => {
    handleNavigateCauseMap({
      level_name: 'Failure Mode',
      parent_path: ['cause_map_PU'],
      selected_key: 'AIR',
      evaluations: [
        {
          key: 'AIR',
          label: 'Abnormal Instrument Reading',
          relevant: true,
          reason: 'The symptom is consistent with an abnormal reading.',
        },
      ],
    });

    expect(getCauseMapSnapshot().levels[0]?.evaluations[0]?.failureRate).toBe(9.13);
  });
});
