import type { BlueprintUpdateReport } from "./types";

/**
 * `previous` with the sheets in `sheetIds` replaced by what `parts` (one scoped check each) found
 * about them. Sheets keep canvas order (`order`); every other sheet's entry is left as it was.
 */
export function mergeSheetChecks(
  previous: BlueprintUpdateReport,
  sheetIds: readonly string[],
  parts: readonly BlueprintUpdateReport[],
  order: readonly string[]
): BlueprintUpdateReport {
  const replaced = new Set(sheetIds);
  const position = (id: string) => {
    const index = order.indexOf(id);
    return index === -1 ? order.length : index;
  };
  return {
    sheets: [
      ...previous.sheets.filter((sheet) => !replaced.has(sheet.id)),
      ...parts.flatMap((part) => part.sheets),
    ].sort((a, b) => position(a.id) - position(b.id)),
    checkedSheetCount: order.length,
    errors: [
      ...previous.errors.filter((error) => !replaced.has(error.sheetId)),
      ...parts.flatMap((part) => part.errors),
    ],
    skipChecks: [
      ...previous.skipChecks.filter((skip) => !replaced.has(skip.sheetId)),
      ...parts.flatMap((part) => part.skipChecks),
    ],
  };
}
