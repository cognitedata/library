/**
 * Shared date/time formatting for Blueprint and reports.
 * Prefer these helpers over ad hoc `toLocaleString` / `toLocaleDateString` calls.
 */

const ABSOLUTE_TIMESTAMP_OPTS: Intl.DateTimeFormatOptions = {
  year: "numeric",
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
};

function coerceDate(value: string | number | Date): Date {
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? new Date() : value;
  }
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? new Date() : d;
}

/**
 * Absolute timestamp for tables/cards (uses runtime default locale — matches legacy `formatTimestamp`).
 */
export function formatAbsoluteTimestamp(
  ts: number | Date,
  options: Intl.DateTimeFormatOptions = ABSOLUTE_TIMESTAMP_OPTS
): string {
  const ms = typeof ts === "number" ? ts : ts.getTime();
  return new Date(ms).toLocaleString(undefined, options);
}

/** Saved-report timestamps (tables and comparison panel). */
export function formatSavedAt(iso: string | number | Date): string {
  const d = coerceDate(iso);
  return Number.isFinite(d.getTime()) ? d.toLocaleString() : String(iso);
}
