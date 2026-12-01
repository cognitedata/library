import { describe, expect, it } from 'vitest';

import { branding } from './branding';

describe('branding', () => {
  it('exposes generic default product name', () => {
    expect(branding.appName).toBe('Asset RCA');
    expect(branding.agent.displayName).toBe('RCA Assistant');
  });

  it('includes the Cognite brand logo', () => {
    expect(branding.logo.light).toBeTruthy();
    expect(branding.logo.alt).toBe('Cognite');
    expect(branding.logo.dark).toBeNull();
  });
});
