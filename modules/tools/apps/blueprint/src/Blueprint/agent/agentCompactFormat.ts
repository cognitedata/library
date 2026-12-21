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
