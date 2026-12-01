/**
 * UUID Generation Utilities
 */

export function generateUuid(): string {
  return crypto.randomUUID();
}
