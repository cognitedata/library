import { describe, expect, it } from 'vitest';

import {
  getInvestigationStepIndex,
  getMaxReachableWorkflowBarIndex,
  getSessionRcaText,
  getWorkflowBarStepIndex,
  hasInvestigationProgress,
  hasInvestigationRcaDraft,
  hasRcaOutput,
} from './investigationNavigation';

import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';


describe(getInvestigationStepIndex.name, () => {
  it('returns step index for investigation pages', () => {
    expect(getInvestigationStepIndex('equipment-overview')).toBe(1);
    expect(getInvestigationStepIndex('report-generation')).toBe(4);
  });

  it('returns -1 for non-workflow pages', () => {
    expect(getInvestigationStepIndex('landing')).toBe(-1);
  });
});

describe(getWorkflowBarStepIndex.name, () => {
  it('returns 0-based index for workflow bar steps', () => {
    expect(getWorkflowBarStepIndex('equipment-overview')).toBe(0);
    expect(getWorkflowBarStepIndex('data-retrieval')).toBe(1);
    expect(getWorkflowBarStepIndex('analysis-rca')).toBe(2);
    expect(getWorkflowBarStepIndex('report-generation')).toBe(3);
  });

  it('returns -1 for intake and non-workflow pages', () => {
    expect(getWorkflowBarStepIndex('incident')).toBe(-1);
    expect(getWorkflowBarStepIndex('landing')).toBe(-1);
  });
});

describe(getMaxReachableWorkflowBarIndex.name, () => {
  it('returns current step when no cached layers exist', () => {
    expect(getMaxReachableWorkflowBarIndex(0, false, false)).toBe(0);
    expect(getMaxReachableWorkflowBarIndex(1, false, false)).toBe(1);
  });

  it('extends reach to data retrieval when evidence is cached', () => {
    expect(getMaxReachableWorkflowBarIndex(0, true, false)).toBe(1);
    expect(getMaxReachableWorkflowBarIndex(1, true, false)).toBe(1);
  });

  it('extends reach through report when RCA is cached', () => {
    expect(getMaxReachableWorkflowBarIndex(0, true, true)).toBe(3);
    expect(getMaxReachableWorkflowBarIndex(2, true, true)).toBe(3);
  });

  it('keeps report locked on the RCA step until RCA output exists', () => {
    expect(getMaxReachableWorkflowBarIndex(2, true, false)).toBe(2);
  });

  it('treats negative current index as equipment overview', () => {
    expect(getMaxReachableWorkflowBarIndex(-1, true, true)).toBe(3);
  });
});

describe(hasRcaOutput.name, () => {
  it('returns true when RCA text is in memory', () => {
    expect(hasRcaOutput('# Draft', false)).toBe(true);
  });

  it('returns true when RCA is stored for the session', () => {
    expect(hasRcaOutput(undefined, true)).toBe(true);
  });

  it('returns false while RCA is still in progress', () => {
    expect(hasRcaOutput(undefined, false)).toBe(false);
    expect(hasRcaOutput('   ', false)).toBe(false);
  });
});

describe(getSessionRcaText.name, () => {
  it('returns trimmed RCA text for the active session key', () => {
    expect(getSessionRcaText('session-1', { 'session-1': '  # Draft  ' })).toBe('# Draft');
  });

  it('returns undefined when the session has no RCA text', () => {
    expect(getSessionRcaText('session-1', {})).toBeUndefined();
    expect(getSessionRcaText(null, { 'session-1': '# Draft' })).toBeUndefined();
  });
});

describe(hasInvestigationRcaDraft.name, () => {
  it('returns true when RCA text is cached for the session', () => {
    expect(
      hasInvestigationRcaDraft('session-1', { 'session-1': '# Draft' }, false),
    ).toBe(true);
  });

  it('returns true when RCA is stored but not yet hydrated into memory', () => {
    expect(hasInvestigationRcaDraft('session-1', {}, true)).toBe(true);
  });
});

describe(hasInvestigationProgress.name, () => {
  it('returns false when session key is missing', () => {
    expect(hasInvestigationProgress(null, { key: createEmptyParsedEvidence() }, {})).toBe(false);
  });

  it('returns false when session has no cached evidence or analysis', () => {
    expect(hasInvestigationProgress('session-1', {}, {})).toBe(false);
  });

  it('returns true when evidence is cached for the session', () => {
    expect(
      hasInvestigationProgress(
        'session-1',
        { 'session-1': createEmptyParsedEvidence() },
        {},
      ),
    ).toBe(true);
  });

  it('returns true when RCA output is cached for the session', () => {
    expect(hasInvestigationProgress('session-1', {}, { 'session-1': 'draft' })).toBe(true);
  });
});
