import { renderHook } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { useOnValueChange } from './useOnValueChange';

describe(useOnValueChange.name, () => {
  it('runs on mount and whenever the value changes, but not on unrelated re-renders', () => {
    const onChange = vi.fn();
    const { rerender } = renderHook(({ value }) => useOnValueChange(value, onChange), {
      initialProps: { value: 'a' },
    });
    expect(onChange.mock.calls).toEqual([['a']]);

    rerender({ value: 'a' });
    expect(onChange).toHaveBeenCalledTimes(1);

    rerender({ value: 'b' });
    expect(onChange.mock.calls).toEqual([['a'], ['b']]);
  });

  it('calls the latest callback without re-running when only the callback changes', () => {
    const first = vi.fn();
    const second = vi.fn();
    const { rerender } = renderHook(({ callback }) => useOnValueChange('same', callback), {
      initialProps: { callback: first },
    });

    rerender({ callback: second });

    expect(first).toHaveBeenCalledTimes(1);
    expect(second).not.toHaveBeenCalled();
  });
});
