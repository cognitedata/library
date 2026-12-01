import { useCallback, useState } from 'react';

/** Increment the key to re-trigger effects that depend on it. */
export function useRetryTrigger(): [retryKey: number, retry: () => void] {
  const [key, setKey] = useState(0);
  const retry = useCallback(() => setKey((k) => k + 1), []);
  return [key, retry];
}
