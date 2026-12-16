export type DocumentPageEntry = {
  dedupeKey: string;
  page: number;
};

/**
 * Groups document entries by `dedupeKey` in order of first appearance,
 * and sorts entries within each document by `page` ascending.
 */
export function orderDocumentsByPage<T extends DocumentPageEntry>(items: readonly T[]): T[] {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const existing = groups.get(item.dedupeKey);
    if (existing) {
      existing.push(item);
    } else {
      groups.set(item.dedupeKey, [item]);
    }
  }

  const result: T[] = [];
  for (const group of groups.values()) {
    group.sort((a, b) => a.page - b.page);
    result.push(...group);
  }

  return result;
}
