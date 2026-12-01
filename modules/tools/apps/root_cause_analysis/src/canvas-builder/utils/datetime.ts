/**
 * Date and Time Utilities
 */

export function nowIsoMs(): string {
  const now = new Date();
  return now.toISOString().replace(/\.\d{3}Z$/, '.000Z');
}
