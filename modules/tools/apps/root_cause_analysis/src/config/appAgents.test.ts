import { describe, expect, it } from 'vitest';

import { appAgents } from './appAgents';

describe('appAgents', () => {
  it('resolves agent IDs from app.json', () => {
    expect(appAgents.dataRetrievalId).toBe('agent_rca_data_retrieval');
    expect(appAgents.rcaAnalysisId).toBe('agent_rca_analysis');
  });
});
