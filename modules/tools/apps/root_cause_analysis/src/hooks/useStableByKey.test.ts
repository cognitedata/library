import { renderHook } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { useStableByKey } from './useStableByKey';

describe(useStableByKey.name, () => {
  it('keeps returning the first object while the key stays the same', () => {
    const first = { id: 1 };
    const { result, rerender } = renderHook(({ value, key }) => useStableByKey(value, key), {
      initialProps: { value: first, key: 'a' },
    });

    rerender({ value: { id: 1 }, key: 'a' });

    expect(result.current).toBe(first);
  });

  it('switches to the new object as soon as the key changes', () => {
    const { result, rerender } = renderHook(({ value, key }) => useStableByKey(value, key), {
      initialProps: { value: { id: 1 }, key: 'a' },
    });
    const next = { id: 2 };

    rerender({ value: next, key: 'b' });

    expect(result.current).toBe(next);
  });
});
