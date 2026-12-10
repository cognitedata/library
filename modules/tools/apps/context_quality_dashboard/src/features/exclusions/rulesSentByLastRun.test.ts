import { describe, expect, it } from 'vitest';

import { recordRulesSent, rulesSentByLastRun } from './rulesSentByLastRun';

function memory(): Pick<Storage, 'getItem' | 'setItem'> {
  const values = new Map<string, string>();
  return { getItem: (key) => values.get(key) ?? null, setItem: (key, value) => void values.set(key, value) };
}

describe('rules sent by the last run', () => {
  it('is 0 before any run, and what the last run carried after it', () => {
    const storage = memory();
    expect(rulesSentByLastRun(storage)).toBe(0);

    recordRulesSent(3, storage);
    expect(rulesSentByLastRun(storage)).toBe(3);
  });

  it('goes back to 0 when a later run, such as a rerun with the defaults, carries none', () => {
    const storage = memory();
    recordRulesSent(3, storage);
    recordRulesSent(0, storage);

    expect(rulesSentByLastRun(storage)).toBe(0);
  });

  it('does not fail when the browser will not store it', () => {
    const blocked = {
      getItem: () => {
        throw new Error('blocked');
      },
      setItem: () => {
        throw new Error('blocked');
      },
    };

    expect(() => recordRulesSent(2, blocked)).not.toThrow();
    expect(rulesSentByLastRun(blocked)).toBe(0);
  });
});
