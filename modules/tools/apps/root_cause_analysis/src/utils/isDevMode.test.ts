import { describe, expect, it } from 'vitest';

import { isDevMode } from '@/utils/isDevMode';

describe(isDevMode.name, () => {
  it('reflects the Vite dev environment flag', () => {
    expect(isDevMode()).toBe(import.meta.env.DEV);
  });
});
