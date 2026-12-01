import { describe, expect, it } from 'vitest';

import { generateUuid } from './uuid';

describe('generateUuid', () => {
  it('returns a string in uuid v4 format', () => {
    const uuid = generateUuid();
    expect(uuid).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
  });

  it('returns unique values on repeated calls', () => {
    const ids = new Set(Array.from({ length: 20 }, generateUuid));
    expect(ids.size).toBe(20);
  });
});
