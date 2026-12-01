import { describe, expect, it, afterEach } from 'vitest';

import {
  clearPaiaSeededInvestigations,
  isPaiaSeededForInvestigation,
  markPaiaSeededForInvestigation,
} from './rcaPaiaSession';

describe('rcaPaiaSession', () => {
  afterEach(() => {
    clearPaiaSeededInvestigations();
  });

  it('tracks seeded investigation session keys', () => {
    expect(isPaiaSeededForInvestigation('session-a')).toBe(false);
    markPaiaSeededForInvestigation('session-a');
    expect(isPaiaSeededForInvestigation('session-a')).toBe(true);
    expect(isPaiaSeededForInvestigation('session-b')).toBe(false);
  });

  it('clears all seeded keys', () => {
    markPaiaSeededForInvestigation('session-a');
    clearPaiaSeededInvestigations();
    expect(isPaiaSeededForInvestigation('session-a')).toBe(false);
  });
});
