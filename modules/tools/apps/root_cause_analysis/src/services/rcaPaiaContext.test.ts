import { describe, expect, it } from 'vitest';

import {
  buildRcaPaiaResourceText,
  buildRcaPaiaVisibleSeedMessage,
  RCA_PAIA_CONTEXT_PREFIX,
  RCA_PAIA_RESOURCE_SUFFIX,
  RCA_PAIA_VISIBLE_SEED_MESSAGE,
} from './rcaPaiaContext';

describe(buildRcaPaiaResourceText.name, () => {
  it('wraps the RCA report with the PBF-style prefix and resource suffix', () => {
    const rcaText = '# Executive Summary\n\nBearing wear.';
    const text = buildRcaPaiaResourceText(rcaText);

    expect(text.startsWith(RCA_PAIA_CONTEXT_PREFIX)).toBe(true);
    expect(text).toContain(rcaText);
    expect(text.endsWith(RCA_PAIA_RESOURCE_SUFFIX)).toBe(true);
    expect(text).toContain('--- RCA REPORT ---');
    expect(text).toContain('--- END RCA REPORT ---');
  });

  it('trims surrounding whitespace from the report body', () => {
    const text = buildRcaPaiaResourceText('  \n# Summary\n  ');
    expect(text).toContain('# Summary');
    expect(text).not.toContain('  \n# Summary\n  ');
  });

  it('throws when the report text is empty', () => {
    expect(() => buildRcaPaiaResourceText('')).toThrow(/required/i);
    expect(() => buildRcaPaiaResourceText('   ')).toThrow(/required/i);
  });
});

describe(buildRcaPaiaVisibleSeedMessage.name, () => {
  it('returns a short visible seed without embedding the report body', () => {
    const message = buildRcaPaiaVisibleSeedMessage();
    expect(message).toBe(RCA_PAIA_VISIBLE_SEED_MESSAGE);
    expect(message).not.toContain('--- RCA REPORT ---');
  });
});
