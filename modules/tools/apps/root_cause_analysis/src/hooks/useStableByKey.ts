import { useState } from 'react';

/**
 * Returns the same `value` object until `key` changes, so an object that callers recreate on every render can be
 * used as an effect dependency without re-running the effect.
 *
 * @param value - the object to keep stable
 * @param key - a string that changes exactly when `value` has meaningfully changed
 */
export function useStableByKey<T>(value: T, key: string): T {
  const [stable, setStable] = useState({ key, value });

  if (stable.key !== key) {
    setStable({ key, value });
    return value;
  }
  return stable.value;
}
