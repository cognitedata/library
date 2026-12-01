import { describe, expect, it } from 'vitest';

import {
  buildInvestigationSessionKey,
  canonicalizeIntakeIdentity,
  hashCanonicalIdentity,
  normalizeProblemDescription,
} from '@/services/investigationSessionKey';

describe('investigationSessionKey', () => {
  const base = {
    assetSpace: 'asset-sp',
    assetExternalId: 'PUMP-01',
    problemDescription: 'High vibration on startup',
  };

  it('builds a stable key from intake identity', () => {
    const key = buildInvestigationSessionKey(base);
    expect(key).toMatch(/^asset:asset-sp:PUMP-01\|id:/);
    expect(buildInvestigationSessionKey(base)).toBe(key);
  });

  it('differentiates same asset with different problem descriptions', () => {
    const keyA = buildInvestigationSessionKey(base);
    const keyB = buildInvestigationSessionKey({
      ...base,
      problemDescription: 'Different issue',
    });
    expect(keyA).not.toBe(keyB);
  });

  it('normalizes problem description whitespace before hashing', () => {
    expect(normalizeProblemDescription('  foo   bar  ')).toBe('foo bar');
    const canonicalA = canonicalizeIntakeIdentity({
      ...base,
      problemDescription: 'foo bar',
    });
    const canonicalB = canonicalizeIntakeIdentity({
      ...base,
      problemDescription: '  foo   bar  ',
    });
    expect(hashCanonicalIdentity(canonicalA)).toBe(hashCanonicalIdentity(canonicalB));
  });

  it('returns null when asset identity is missing', () => {
    expect(
      buildInvestigationSessionKey({
        assetSpace: '',
        assetExternalId: 'PUMP-01',
        problemDescription: 'x',
      }),
    ).toBeNull();
  });

  it('includes new identity fields automatically in the key', () => {
    const keyWithout = buildInvestigationSessionKey(base);
    const keyWithExtra = buildInvestigationSessionKey({
      ...base,
      notificationSpace: 'notif-sp',
      notificationExternalId: 'NOTIF-1',
    });
    expect(keyWithout).not.toBe(keyWithExtra);
    expect(keyWithExtra).toContain('notification:notif-sp:NOTIF-1');
  });
});
