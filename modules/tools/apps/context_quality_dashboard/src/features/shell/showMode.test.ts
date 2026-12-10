import { describe, expect, it } from 'vitest';

import { showsConfigured, showsDefault, visibleTabs } from './showMode';

describe('what each choice of Show shows', () => {
  it('shows the default dimensions for both and for default, and the configured metrics for both and for configured', () => {
    expect([showsDefault(undefined), showsDefault('default'), showsDefault('configured')]).toEqual([true, true, false]);
    expect([showsConfigured(undefined), showsConfigured('default'), showsConfigured('configured')]).toEqual([
      true,
      false,
      true,
    ]);
  });
});

describe(visibleTabs.name, () => {
  it('keeps every tab for both and for default', () => {
    expect(visibleTabs(undefined)).toEqual(['overview', 'dimensions', 'issues', 'configuration']);
    expect(visibleTabs('default')).toEqual(['overview', 'dimensions', 'issues', 'configuration']);
  });

  it('leaves out Issues for configured only, because the issues are found in the default dimensions', () => {
    expect(visibleTabs('configured')).toEqual(['overview', 'dimensions', 'configuration']);
  });
});
