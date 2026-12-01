import { describe, expect, it } from 'vitest';

import {
  extractJsonFromLlmContent,
  parseRcaCanvasLayoutPlan,
} from './rcaCanvasLayoutTypes';

describe(parseRcaCanvasLayoutPlan.name, () => {
  it('parses a valid layout plan with steps and fdm refs', () => {
    const plan = parseRcaCanvasLayoutPlan({
      rcas: [
        {
          groupNumber: 1,
          title: 'Bearing wear',
          rootCauseStatement: 'Worn bearing',
          stickyNote: { text: 'Summary' },
          steps: [
            {
              stepNumber: 1,
              question: 'Why vibration?',
              answer: 'Imbalance',
              fdmRefs: [
                {
                  resourceType: 'impactincident',
                  space: 'sp',
                  externalId: 'inc-1',
                  label: 'Incident',
                },
              ],
              textOnlyEvidence: ['Operator log'],
            },
          ],
        },
      ],
    });

    expect(plan.rcas).toHaveLength(1);
    expect(plan.rcas[0].steps[0].fdmRefs[0]).toEqual({
      resourceType: 'incident',
      space: 'sp',
      externalId: 'inc-1',
      label: 'Incident',
    });
    expect(plan.rcas[0].steps[0].textOnlyEvidence).toEqual(['Operator log']);
  });

  it('throws when rcas is missing or empty', () => {
    expect(() => parseRcaCanvasLayoutPlan({})).toThrow(/rcas array/);
    expect(() => parseRcaCanvasLayoutPlan({ rcas: [] })).toThrow(/at least one RCA/);
  });
});

describe(extractJsonFromLlmContent.name, () => {
  it('parses fenced JSON and embedded objects', () => {
    const fenced = extractJsonFromLlmContent('```json\n{"rcas":[]}\n```');
    expect(fenced).toEqual({ rcas: [] });

    const embedded = extractJsonFromLlmContent('Here is the plan: {"rcas":[]} trailing text');
    expect(embedded).toEqual({ rcas: [] });
  });

  it('throws when no JSON object is present', () => {
    expect(() => extractJsonFromLlmContent('no json here')).toThrow(/No JSON object/);
  });
});
