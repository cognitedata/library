import { SHEET_CHECK_MESSAGES } from "@/Blueprint/updates/annotation-source";
import type { UpdateRowKind } from "@/Blueprint/updates/types";

export const KIND_LABELS: Record<UpdateRowKind, string> = {
  added: "Added",
  removed: "Removed",
  assetChanged: "Asset changed",
  moved: "Moved",
  version: "New document version",
};

/** The pill colours of each kind, matching the highlights on the sheet. */
export const KIND_PILL_CLASSES: Record<UpdateRowKind, string> = {
  added: "bg-green-100 text-green-800",
  removed: "bg-red-100 text-red-800",
  assetChanged: "bg-amber-100 text-amber-800",
  moved: "bg-blue-100 text-blue-800",
  version: "bg-blue-100 text-blue-800",
};

const CHECK_REASONS = new Set<string>(Object.values(SHEET_CHECK_MESSAGES));

/** Reasons read as "Couldn't check this sheet. <reason>"; every other message is a sentence of its own. */
export const checkErrorText = (message: string) =>
  CHECK_REASONS.has(message) && message !== SHEET_CHECK_MESSAGES.missing
    ? `Couldn't check this sheet. ${message}`
    : message;
