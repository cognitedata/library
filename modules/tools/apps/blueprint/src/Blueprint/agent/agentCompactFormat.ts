/** Default row cap for agent-facing list/search tools (token budget). */
export const AGENT_QUERY_DEFAULT_LIMIT = 10;

/** Hard max row cap for agent-facing list/search tools. */
export const AGENT_QUERY_MAX_LIMIT = 200;

/** DMS `in` filter batch size for canvas asset externalIds. */
export const CANVAS_ASSET_IN_BATCH = 2000;

/** Always included on instance rows unless explicitly duplicated in `properties`. */
export const BASE_INSTANCE_COLUMNS = ["space", "externalId", "name", "description"] as const;

export type TabularCell = string | number | boolean | null | undefined;

function escapeCell(value: TabularCell): string {
  if (value == null) return "";
  const s = String(value);
  if (s.includes(",") || s.includes("\n") || s.includes('"')) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

/** TOON-style tabular encoding for uniform arrays (token-efficient vs JSON). */
export function encodeTabularRows(
  rows: Array<Record<string, TabularCell>>,
  columns: readonly string[]
): string {
  if (rows.length === 0) {
    return `[0,]{${columns.join(",")}}:`;
  }
  const header = `[${rows.length},]{${columns.join(",")}}:`;
  const body = rows.map((row) => `  ${columns.map((c) => escapeCell(row[c])).join(",")}`);
  return [header, ...body].join("\n");
}

export function formatAgentMeta(meta: Record<string, TabularCell>): string {
  return Object.entries(meta)
    .map(([k, v]) => `${k}=${v ?? ""}`)
    .join(" ");
}

/** Compact tool payload: optional meta lines + tabular block wrapped in ```toon fence. */
export function formatAgentQueryResult(
  meta: Record<string, TabularCell>,
  rows: Array<Record<string, TabularCell>>,
  columns: readonly string[]
): string {
  const metaLine = formatAgentMeta(meta);
  const table = encodeTabularRows(rows, columns);
  return `${metaLine}\n\`\`\`toon\n${table}\n\`\`\``;
}

/** Shrink view property type defs for get_view_properties (avoid JSON.stringify per field). */
export function simplifyViewPropertyType(def: unknown): string {
  if (!def || typeof def !== "object") return "unknown";
  const d = def as { type?: unknown };
  const t = d.type;
  if (typeof t === "string") return t;
  if (t && typeof t === "object" && "type" in t) {
    const inner = (t as { type?: unknown }).type;
    if (typeof inner === "string") return inner;
  }
  return "complex";
}

export function parseAgentQueryLimit(raw: unknown, defaultCap = AGENT_QUERY_DEFAULT_LIMIT): number {
  const n = Number(raw);
  const base = Number.isFinite(n) && n > 0 ? n : defaultCap;
  return Math.max(1, Math.min(AGENT_QUERY_MAX_LIMIT, Math.floor(base)));
}

export function chunkArray<T>(items: T[], size: number): T[][] {
  if (size <= 0 || items.length === 0) return items.length === 0 ? [] : [items];
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    out.push(items.slice(i, i + size));
  }
  return out;
}
