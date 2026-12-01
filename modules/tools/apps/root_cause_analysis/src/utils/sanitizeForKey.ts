/** Sanitize a value for use in sessionStorage key segments. */
export function sanitizeForKey(value: string): string {
  return value.replace(/[^a-zA-Z0-9@._-]+/g, '_');
}
