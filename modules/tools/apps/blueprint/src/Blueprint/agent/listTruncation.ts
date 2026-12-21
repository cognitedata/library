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
