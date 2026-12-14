import { attachmentSheet, buildNodeIndex } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import type Konva from "konva";

export type SelectionSummary = {
  total: number;
  sheets: number;
  drawings: number;
  text: number;
  timeSeries: number;
  other: number;
  /** Items that are not selected themselves but belong to a selected sheet and go with it. */
  attached: number;
};

const DRAWING_TYPES: ReadonlySet<unknown> = new Set(["RECT", "CIRCLE", "LINE", "PATH"]);

function hasValue(value: unknown): boolean {
  return value !== undefined && value !== null && String(value).trim() !== "";
}

/** What a selection holds, and how many unselected items ride along with its sheets. */
export function summarizeSelection(
  ornate: Pick<CogniteOrnate, "layers"> | undefined,
  nodes: readonly Konva.Node[]
): SelectionSummary {
  const summary: SelectionSummary = {
    total: nodes.length,
    sheets: 0,
    drawings: 0,
    text: 0,
    timeSeries: 0,
    other: 0,
    attached: 0,
  };
  const sheets = new Set<Konva.Node>();
  for (const node of nodes) {
    const { type } = node.attrs;
    if (type === "FILE_URL") {
      summary.sheets += 1;
      sheets.add(node);
    } else if (hasValue(node.attrs.coreTimeseriesExternalId)) summary.timeSeries += 1;
    else if (type === "TEXT") summary.text += 1;
    else if (DRAWING_TYPES.has(type)) summary.drawings += 1;
    else summary.other += 1;
  }
  if (!ornate || sheets.size === 0) return summary;

  const selected = new Set(nodes);
  const sheetIds = new Set([...sheets].map((sheet) => String(sheet.id())));
  const index = buildNodeIndex(ornate);
  const seen = new Set<Konva.Node>();
  for (const candidates of index.values()) {
    for (const node of candidates) {
      if (seen.has(node)) continue;
      seen.add(node);
      // Sheets and their tool wrapper groups are the sheet itself, not something attached to it.
      if (selected.has(node) || node.attrs.type === "FILE_URL" || node.attrs.wrapsFileId) continue;
      const host = attachmentSheet(node, index);
      if (host && sheetIds.has(String(host.id()))) summary.attached += 1;
    }
  }
  return summary;
}

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`;

/** "2 sheets, 14 drawings, 1 text" - only the kinds that are present. */
export function describeSelection(summary: SelectionSummary): string {
  const parts: string[] = [];
  if (summary.sheets) parts.push(plural(summary.sheets, "sheet", "sheets"));
  if (summary.drawings) parts.push(plural(summary.drawings, "drawing", "drawings"));
  if (summary.text) parts.push(`${summary.text} text`);
  if (summary.timeSeries) parts.push(plural(summary.timeSeries, "time series", "time series"));
  if (summary.other) parts.push(plural(summary.other, "other item", "other items"));
  return parts.join(", ");
}

export function describeAttached(count: number): string {
  return `Includes ${plural(count, "attached item", "attached items")}. They move and delete with the sheet.`;
}
