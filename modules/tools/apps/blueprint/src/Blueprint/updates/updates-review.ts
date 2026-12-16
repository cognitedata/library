import { type UpdateRowEntry, updateRowEntries } from "./blueprint-updates";
import type { BlueprintUpdateReport } from "./types";

export type ReviewRow = UpdateRowEntry & {
  /** The user said no to this change; it stays listed until CDF and the blueprint match. */
  declined: boolean;
};

export type ReviewSheet = {
  id: string;
  label: string;
  errors: string[];
  notes?: string[];
  blockedReason?: string;
  /** Changes nobody has answered yet. */
  newRows: ReviewRow[];
  declinedRows: ReviewRow[];
  /** The sheet gets a new document version: it can be shown before and after. */
  hasAfterView: boolean;
};

export type UpdatesReview = {
  sheets: ReviewSheet[];
  /** Changes that can be accepted and nobody has answered yet: the tab's badge. */
  newCount: number;
};

export const EMPTY_REVIEW: UpdatesReview = { sheets: [], newCount: 0 };

/** The report's changes sorted into New and Declined, per sheet. */
export function reviewUpdates(
  report: BlueprintUpdateReport | undefined,
  declined: ReadonlySet<string>
): UpdatesReview {
  if (!report) return EMPTY_REVIEW;
  const entries = updateRowEntries(report.sheets);
  let newCount = 0;
  const sheets = report.sheets.map((sheet): ReviewSheet => {
    const rows = entries
      .filter((entry) => entry.sheetId === sheet.id)
      .map((entry): ReviewRow => ({ ...entry, declined: declined.has(entry.id) }));
    const newRows = rows.filter((row) => !row.declined);
    newCount += newRows.filter((row) => !row.row.blocked).length;
    return {
      id: sheet.id,
      label: sheet.label,
      errors: sheet.errors,
      ...(sheet.notes ? { notes: sheet.notes } : {}),
      ...(sheet.blockedReason ? { blockedReason: sheet.blockedReason } : {}),
      newRows,
      declinedRows: rows.filter((row) => row.declined),
      hasAfterView: sheet.changes.some((change) => change.afterDocument !== undefined),
    };
  });
  return { sheets, newCount };
}

/** The ids of every change of the report. */
export function reportRowIds(report: BlueprintUpdateReport | undefined): Set<string> {
  return new Set((report ? updateRowEntries(report.sheets) : []).map((entry) => entry.id));
}

/**
 * Prefixes of the ids of changes that could not be looked for: the sheets and sources the last
 * check could not read or left to another source. Nothing is known about their changes, so
 * declined ones stay remembered.
 */
export function unreadRowPrefixes(report: BlueprintUpdateReport): string[] {
  return [...report.errors, ...report.skipChecks].map(
    ({ sheetId, sourceId }) => `${sheetId}|${sourceId}:`
  );
}
