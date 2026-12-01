import { describe, expect, it } from 'vitest';

import { nowIsoMs } from './datetime';

describe('nowIsoMs', () => {
  it('returns an ISO string', () => {
    const result = nowIsoMs();
    expect(() => new Date(result)).not.toThrow();
    expect(new Date(result).toISOString().startsWith('20')).toBe(true);
  });

  it('ends with .000Z', () => {
    const result = nowIsoMs();
    expect(result).toMatch(/\.000Z$/);
  });

  it('returns a string within 1 second of the current time', () => {
    const beforeSec = Math.floor(Date.now() / 1000);
    const result = nowIsoMs();
    const afterSec = Math.floor(Date.now() / 1000) + 1;
    const resultSec = Math.floor(new Date(result).getTime() / 1000);
    expect(resultSec).toBeGreaterThanOrEqual(beforeSec);
    expect(resultSec).toBeLessThanOrEqual(afterSec);
  });
});
