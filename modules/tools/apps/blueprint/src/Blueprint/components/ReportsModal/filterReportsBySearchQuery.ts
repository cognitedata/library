import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { formatSavedAt } from "@/utils/datetime";

/**
 * Client-side filter for the reports sidebar (name, author, saved-at label).
 */
export function filterReportsBySearchQuery(
  rows: SavedBlueprintReport[],
  query: string
): SavedBlueprintReport[] {
  const q = query.trim().toLowerCase();
  if (!q) return rows;
  return rows.filter((row) => {
    if (row.name.toLowerCase().includes(q)) return true;
    if (row.savedByEmail.toLowerCase().includes(q)) return true;
    try {
      const savedLabel = formatSavedAt(row.savedAt).toLowerCase();
      if (savedLabel.includes(q)) return true;
    } catch {
      /* ignore */
    }
    if (String(row.savedAt).toLowerCase().includes(q)) return true;
    return false;
  });
}
