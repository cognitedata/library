/** Standard list truncation metadata returned by agent list tools. */
export type ListTruncationMeta = {
  totalCount: number;
  returnedCount: number;
  truncated: boolean;
  cap?: number;
};

export const LIST_RESULT_CAPS = {
  queryAssetsMatchingCondition: 200,
  getCanvasAssetGroups: 500,
  getCommentThreads: 100,
  evaluateRuleGroup: 2000,
} as const;

export function buildListTruncationMeta(
  totalCount: number,
  returnedCount: number,
  cap: number
): ListTruncationMeta {
  const truncated = totalCount > returnedCount;
  return {
    totalCount,
    returnedCount,
    truncated,
    ...(truncated ? { cap } : {}),
  };
}

/** Slice `items` to `cap` and attach standard truncation metadata. */
export function applyListCap<T>(items: T[], cap: number): { items: T[] } & ListTruncationMeta {
  const totalCount = items.length;
  const sliced = items.slice(0, cap);
  return {
    items: sliced,
    ...buildListTruncationMeta(totalCount, sliced.length, cap),
  };
}

/**
 * Paginated slice: returns `cap` items starting at `offset`.
 * `truncated` is true when more items remain after this page.
 * Returns `nextOffset` when truncated so callers know where to continue.
 */
export function applyListPage<T>(
  items: T[],
  cap: number,
  offset: number
): { items: T[]; offset: number; nextOffset?: number } & ListTruncationMeta {
  const totalCount = items.length;
  const safeOffset = Math.max(0, Math.min(Math.floor(offset), totalCount));
  const sliced = items.slice(safeOffset, safeOffset + cap);
  const returnedCount = sliced.length;
  const truncated = safeOffset + returnedCount < totalCount;
  return {
    items: sliced,
    offset: safeOffset,
    totalCount,
    returnedCount,
    truncated,
    ...(truncated ? { cap, nextOffset: safeOffset + returnedCount } : {}),
  };
}

export function parseListLimitArg(
  args: Record<string, unknown>,
  defaultCap: number,
  maxCap: number
): number {
  const raw = Number(args.limit);
  const base = Number.isFinite(raw) && raw > 0 ? raw : defaultCap;
  return Math.max(1, Math.min(maxCap, Math.floor(base)));
}
