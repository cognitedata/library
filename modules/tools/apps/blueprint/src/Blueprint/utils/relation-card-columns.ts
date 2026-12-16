/**
 * Keeps requested relation-card columns that exist on loaded instances.
 * Views are expected to expose CDM `name` and `description` (CogniteDescribable);
 * users can pick other columns via the in-card picker (localStorage).
 */
export function resolveRelationDisplayColumns(requested: string[], available: string[]): string[] {
  const availableSet = new Set(available);
  const result: string[] = [];
  const seen = new Set<string>();

  for (const col of requested) {
    if (availableSet.has(col) && !seen.has(col)) {
      result.push(col);
      seen.add(col);
    }
  }

  return result;
}
