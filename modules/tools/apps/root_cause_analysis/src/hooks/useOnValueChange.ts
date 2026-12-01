import { useEffect, useRef } from 'react';

/**
 * Runs `onChange` after render on mount and whenever `value` changes. Re-renders that keep `value` the same do
 * not run it, and a new `onChange` function alone does not either (the latest one is called).
 *
 * Use it to reset local state or refs when a key such as a session id changes.
 *
 * @param value - the key to watch
 * @param onChange - called with the new value
 */
export function useOnValueChange<T>(value: T, onChange: (value: T) => void): void {
  const onChangeRef = useRef(onChange);
  const previousRef = useRef<{ value: T } | null>(null);

  useEffect(() => {
    onChangeRef.current = onChange;
  });

  useEffect(() => {
    if (previousRef.current !== null && Object.is(previousRef.current.value, value)) {
      return;
    }
    previousRef.current = { value };
    onChangeRef.current(value);
  }, [value]);
}
