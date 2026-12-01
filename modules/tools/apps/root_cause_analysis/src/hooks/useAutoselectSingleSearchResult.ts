import { useEffect, useRef } from 'react';

import { useOnValueChange } from '@/hooks/useOnValueChange';

const DEFAULT_MIN_QUERY_LENGTH = 2;

export function shouldAutoselectSingleSearchResult(options: {
  enabled: boolean;
  activeQuery: string;
  minQueryLength: number;
  isSearching: boolean;
  resultCount: number;
}): boolean {
  const { enabled, activeQuery, minQueryLength, isSearching, resultCount } = options;
  return (
    enabled &&
    !isSearching &&
    activeQuery.length >= minQueryLength &&
    resultCount === 1
  );
}

/**
 * When a search returns exactly one row, invoke `onSelect` once per query.
 */
export function useAutoselectSingleSearchResult<T>(options: {
  enabled: boolean;
  activeQuery: string;
  minQueryLength?: number;
  isSearching: boolean;
  results: T[];
  resetKey?: string;
  onSelect: (result: T) => void;
}): void {
  const {
    enabled,
    activeQuery,
    minQueryLength = DEFAULT_MIN_QUERY_LENGTH,
    isSearching,
    results,
    resetKey = '',
    onSelect,
  } = options;

  const consumedQueryRef = useRef<string | null>(null);

  useOnValueChange(resetKey, () => {
    consumedQueryRef.current = null;
  });

  useEffect(() => {
    if (
      !shouldAutoselectSingleSearchResult({
        enabled,
        activeQuery,
        minQueryLength,
        isSearching,
        resultCount: results.length,
      })
    ) {
      return;
    }

    if (consumedQueryRef.current === activeQuery) {
      return;
    }

    consumedQueryRef.current = activeQuery;
    onSelect(results[0]);
  }, [enabled, activeQuery, minQueryLength, isSearching, results, onSelect]);
}
