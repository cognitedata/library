/** Narrow a value that a test expects to exist, failing with a clear message instead of using `!`. */
export function defined<T>(value: T | null | undefined, name = 'value'): T {
  if (value === null || value === undefined) {
    throw new Error(`Expected ${name} to be defined`);
  }
  return value;
}
