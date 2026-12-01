import { useCallback, useEffect, useRef, useState } from 'react';

export function useDebouncedSearch(
  debounceMs = 300,
  minLength = 1,
): {
  debouncedQuery: string;
  search: (query: string) => void;
  clearSearch: () => void;
} {
  const [debouncedQuery, setDebouncedQuery] = useState('');
  const timerRef = useRef<ReturnType<typeof setTimeout>>(undefined);

  const search = useCallback(
    (query: string) => {
      clearTimeout(timerRef.current);
      if (query.length < minLength) {
        setDebouncedQuery('');
        return;
      }
      timerRef.current = setTimeout(() => {
        setDebouncedQuery(query);
      }, debounceMs);
    },
    [debounceMs, minLength],
  );

  const clearSearch = useCallback(() => {
    clearTimeout(timerRef.current);
    setDebouncedQuery('');
  }, []);

  useEffect(() => {
    return () => clearTimeout(timerRef.current);
  }, []);

  return { debouncedQuery, search, clearSearch };
}
