import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { useDebouncedSearch } from '@/hooks/useDebouncedSearch';

describe(useDebouncedSearch.name, () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('debounces query updates', () => {
    const { result } = renderHook(() => useDebouncedSearch(300, 2));

    act(() => {
      result.current.search('ab');
    });
    expect(result.current.debouncedQuery).toBe('');

    act(() => {
      vi.advanceTimersByTime(300);
    });
    expect(result.current.debouncedQuery).toBe('ab');
  });

  it('clears debounced query when input is below minimum length', () => {
    const { result } = renderHook(() => useDebouncedSearch(300, 2));

    act(() => {
      result.current.search('a');
    });
    act(() => {
      vi.advanceTimersByTime(300);
    });

    expect(result.current.debouncedQuery).toBe('');
  });

  it('clearSearch resets debounced query and pending timer', () => {
    const { result } = renderHook(() => useDebouncedSearch(300, 1));

    act(() => {
      result.current.search('pump');
    });
    act(() => {
      result.current.clearSearch();
    });
    act(() => {
      vi.advanceTimersByTime(300);
    });

    expect(result.current.debouncedQuery).toBe('');
  });
});
