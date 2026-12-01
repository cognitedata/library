import { renderHook } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { useColorRampTheme } from '@/hooks/useColorRampTheme';

describe(useColorRampTheme.name, () => {
  it('throws when used outside ColorRampThemeProvider', () => {
    expect(() => renderHook(() => useColorRampTheme())).toThrow(
      'useColorRampTheme must be used within ColorRampThemeProvider',
    );
  });
});
