import { formatAbsoluteTimestamp } from "@/utils/datetime";
import { formatValue } from "@/utils/timeseries";

export const EMPTY_CARD_FIELD_VALUE = "—";

/** Longest JSON shown for an object value before it is cut with "…". */
export const CARD_FIELD_JSON_MAX_LENGTH = 200;

export type DirectRelationRef = { space: string; externalId: string };

export type FormatCardFieldValueOptions = {
  /** Display names of direct relation targets, keyed `space:externalId`. */
  relationNames?: ReadonlyMap<string, string>;
};

/** DMS `date` values. */
const ISO_DATE = /^(\d{4})-(\d{2})-(\d{2})$/;
/** DMS `timestamp` values: always with a time zone. */
const ISO_DATE_TIME =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})$/;

const DATE_ONLY_OPTS: Intl.DateTimeFormatOptions = {
  year: "numeric",
  month: "short",
  day: "numeric",
};

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** `{ space, externalId }` (or a bare `{ externalId }`) as DMS returns a direct relation. */
function relationExternalId(value: Record<string, unknown>): string | undefined {
  return typeof value.externalId === "string" && value.externalId.trim()
    ? value.externalId
    : undefined;
}

function asDirectRelationRef(value: unknown): DirectRelationRef | undefined {
  if (!isPlainObject(value)) return undefined;
  const externalId = relationExternalId(value);
  return externalId && typeof value.space === "string" && value.space
    ? { space: value.space, externalId }
    : undefined;
}

function trimTrailingZeros(text: string): string {
  return text.includes(".") ? text.replace(/0+$/, "").replace(/\.$/, "") : text;
}

/** Whole numbers as they are, others to 3 decimals (3 significant digits below 1). */
function formatCardNumber(value: number): string {
  if (!Number.isFinite(value)) return String(value);
  if (Number.isInteger(value)) return formatValue(value, 0);
  const abs = Math.abs(value);
  const decimals = abs >= 1 ? 3 : Math.min(12, 2 - Math.floor(Math.log10(abs)));
  return trimTrailingZeros(formatValue(value, decimals));
}

function formatCardString(value: string): string | undefined {
  const text = value.trim();
  if (!text) return undefined;
  const date = ISO_DATE.exec(text);
  if (date) {
    const local = new Date(Number(date[1]), Number(date[2]) - 1, Number(date[3]));
    return Number.isNaN(local.getTime()) ? text : formatAbsoluteTimestamp(local, DATE_ONLY_OPTS);
  }
  if (ISO_DATE_TIME.test(text)) {
    const ms = Date.parse(text);
    return Number.isNaN(ms) ? text : formatAbsoluteTimestamp(ms);
  }
  return text;
}

function formatCardJson(value: object): string {
  let json: string;
  try {
    json = JSON.stringify(value) ?? "";
  } catch {
    return "{…}";
  }
  return json.length > CARD_FIELD_JSON_MAX_LENGTH
    ? `${json.slice(0, CARD_FIELD_JSON_MAX_LENGTH)}…`
    : json;
}

/**
 * One line of text for a property value on a card, the file inspector or a relation table.
 * `undefined` means empty: show {@link EMPTY_CARD_FIELD_VALUE}.
 */
export function formatCardFieldValue(
  value: unknown,
  options: FormatCardFieldValueOptions = {}
): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value === "string") return formatCardString(value);
  if (typeof value === "number") return formatCardNumber(value);
  if (typeof value === "boolean") return value ? "Yes" : "No";
  if (typeof value === "bigint") return value.toString();
  if (Array.isArray(value)) {
    const parts = value
      .map((item) => formatCardFieldValue(item, options))
      .filter((part): part is string => part !== undefined);
    return parts.length > 0 ? parts.join(", ") : undefined;
  }
  if (isPlainObject(value)) {
    const externalId = relationExternalId(value);
    if (externalId) {
      const ref = asDirectRelationRef(value);
      return (ref && options.relationNames?.get(`${ref.space}:${ref.externalId}`)) || externalId;
    }
    return formatCardJson(value);
  }
  return String(value);
}

/** Direct relation targets in `record[key]` for the given keys (arrays included), de-duplicated. */
export function collectDirectRelationRefs(
  record: Record<string, unknown> | null | undefined,
  keys: readonly string[]
): DirectRelationRef[] {
  if (!record) return [];
  const refs = new Map<string, DirectRelationRef>();
  const add = (value: unknown) => {
    const ref = asDirectRelationRef(value);
    if (ref) refs.set(`${ref.space}:${ref.externalId}`, ref);
  };
  for (const key of keys) {
    const value = record[key];
    if (Array.isArray(value)) value.forEach(add);
    else add(value);
  }
  return [...refs.values()];
}

export function labelForCardFieldKey(key: string, dmDisplayName?: string): string {
  if (dmDisplayName?.trim()) return dmDisplayName.trim();
  const spaced = key.replace(/([A-Z])/g, " $1").replace(/_/g, " ");
  return spaced.charAt(0).toUpperCase() + spaced.slice(1);
}
