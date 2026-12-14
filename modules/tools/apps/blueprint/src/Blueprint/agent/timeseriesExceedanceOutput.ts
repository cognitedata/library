/** Single Mode B exceedance point (ISO timestamp — see timeseries-exceedance-mode.test.ts). */
export type ExceedancePoint = {
  timestamp: string;
  value: unknown;
  ruleName: string | null;
  ruleExpression: string;
  metadata: Record<string, string>;
};

export type ModeBExceedanceItem = {
  externalId: string;
  name: string;
  noRuleGroups?: boolean;
  note?: string;
  ruleGroupName?: string;
  windowStart?: string;
  windowEnd?: string;
  totalDatapoints?: number;
  exceedanceCount: number;
  exceedancesTruncated?: boolean;
  exceedances: ExceedancePoint[];
};

export type ModeBExceedanceItemOutput = Omit<ModeBExceedanceItem, "exceedances"> & {
  exceedances?: ExceedancePoint[];
  firstExceedance?: ExceedancePoint | null;
  lastExceedance?: ExceedancePoint | null;
  ruleExpression?: string | null;
  basis?: string | null;
  remediation?: string | null;
};

/**
 * When summaryOnly is true, drop the full exceedances[] list and keep counts plus first/last point.
 * noRuleGroups items are unchanged (no exceedances to summarize).
 */
export function formatModeBExceedanceItem(
  item: ModeBExceedanceItem,
  summaryOnly: boolean
): ModeBExceedanceItemOutput {
  if (!summaryOnly || item.noRuleGroups) {
    return item;
  }

  const exceedances = item.exceedances ?? [];
  const first = exceedances[0] ?? null;
  const last = exceedances.length > 0 ? (exceedances[exceedances.length - 1] ?? null) : null;
  const { exceedances: _omit, ...rest } = item;

  return {
    ...rest,
    exceedanceCount: item.exceedanceCount,
    ...(item.exceedancesTruncated === true && { exceedancesTruncated: true }),
    firstExceedance: first,
    lastExceedance: last,
    ruleExpression: first?.ruleExpression ?? null,
    basis: first?.metadata?.basis ?? null,
    remediation: first?.metadata?.remediation ?? null,
  };
}

export function countModeBItemsWithExceedances(
  items: Array<{ exceedanceCount?: number; noRuleGroups?: boolean }>
): number {
  return items.filter((i) => !i.noRuleGroups && (i.exceedanceCount ?? 0) > 0).length;
}
