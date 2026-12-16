import type Konva from "konva";

import { sheetPage } from "./annotation-diff";

export const SHEET_CHANGED_MESSAGE =
  "This sheet's document changed after the check, so the sheet was left as it is.";

/** What a sheet showed when it was checked: its document, the version it pins and its page. */
export type SheetIdentity = {
  space: string | undefined;
  externalId: string | undefined;
  version: unknown;
  page: number;
};

export function readSheetIdentity(sheet: Konva.Node): SheetIdentity {
  const reference: { space?: unknown; externalId?: unknown } | undefined =
    sheet.getAttr("fileReference");
  return {
    space: typeof reference?.space === "string" ? reference.space : undefined,
    externalId: typeof reference?.externalId === "string" ? reference.externalId : undefined,
    version: sheet.getAttr("sheetSourceVersion"),
    page: sheetPage(sheet),
  };
}

export function sameSheetIdentity(a: SheetIdentity, b: SheetIdentity): boolean {
  return (
    a.space === b.space &&
    a.externalId === b.externalId &&
    a.version === b.version &&
    a.page === b.page
  );
}

export function lockedBoxesNote(count: number): string {
  return `Skipped: ${count} locked ${count === 1 ? "box" : "boxes"}`;
}
