/**
 * Stable list order. Every sort ends on the id, so equal names or orders never fall back to
 * whatever order the server or an evaluation pass happened to return.
 */

export function compareIds(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

const nameCollator = new Intl.Collator(undefined, { sensitivity: "base", numeric: true });

/** By name (case-insensitive, numbers in order), then id. */
export function sortByNameThenId<T extends { id: string; name?: string }>(
  items: readonly T[]
): T[] {
  return [...items].sort(
    (a, b) => nameCollator.compare(a.name ?? "", b.name ?? "") || compareIds(a.id, b.id)
  );
}

/** Items in the order their ids have in `list`; ids the list lacks go last, by id. */
export function sortByListOrder<T>(
  items: readonly T[],
  idOf: (item: T) => string,
  list: readonly { id: string }[] | undefined
): T[] {
  const position = new Map((list ?? []).map((entry, index) => [entry.id, index]));
  const rank = (item: T) => position.get(idOf(item)) ?? Number.POSITIVE_INFINITY;
  return [...items].sort((a, b) => {
    const ra = rank(a);
    const rb = rank(b);
    return ra === rb ? compareIds(idOf(a), idOf(b)) : ra < rb ? -1 : 1;
  });
}

/** The order for an item added after `items`: the largest order + 1 (no order counts as its index). */
export function nextDisplayOrder(items: readonly { displayOrder?: number }[] | undefined): number {
  let max = -1;
  (items ?? []).forEach((item, index) => {
    const order = Number.isFinite(item.displayOrder) ? (item.displayOrder as number) : index;
    if (order > max) max = order;
  });
  return max + 1;
}

/**
 * A refetched list in the order already on screen: ids shown before keep their place, new ids
 * follow in the order they came. Returns `incoming` itself when nothing moves.
 */
export function keepOnScreenOrder<T extends { id: string }>(
  incoming: readonly T[],
  onScreen: readonly { id: string }[] | undefined
): readonly T[] {
  if (!onScreen?.length || incoming.length < 2) return incoming;
  const byId = new Map(incoming.map((item) => [item.id, item]));
  const kept: T[] = [];
  for (const { id } of onScreen) {
    const item = byId.get(id);
    if (item) {
      kept.push(item);
      byId.delete(id);
    }
  }
  const ordered = [...kept, ...incoming.filter((item) => byId.has(item.id))];
  return ordered.every((item, index) => item === incoming[index]) ? incoming : ordered;
}

/** Instance rows by `compare`, then space and externalId (the whole order without `compare`). */
export function sortInstanceRows<T extends { space: string; externalId: string }>(
  rows: readonly T[],
  compare?: (a: T, b: T) => number
): T[] {
  return [...rows].sort(
    (a, b) =>
      (compare?.(a, b) ?? 0) ||
      compareIds(a.space, b.space) ||
      compareIds(a.externalId, b.externalId)
  );
}
