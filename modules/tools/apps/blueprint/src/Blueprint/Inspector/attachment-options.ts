import { sheetLabel } from "@/Blueprint/updates/sheets";
import { attachmentDisabledReason } from "@/ornate/attachment";
import { attachmentSheet, buildNodeIndex } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import type Konva from "konva";

export type SheetOption = { value: string; label: string; isDisabled: boolean };

const pageOf = (sheet: Konva.Node) => Number(sheet.attrs.pageNumber) || 1;

/** Sheets by document name (numbers in names in numeric order), then by page. */
export function sheetOptions(sheets: readonly Konva.Node[]): SheetOption[] {
  const byName = (sheet: Konva.Node) =>
    String(sheet.attrs.fileName || sheet.attrs.fileReference?.externalId || sheet.id());
  return [...sheets]
    .sort(
      (a, b) =>
        byName(a).localeCompare(byName(b), undefined, { numeric: true, sensitivity: "base" }) ||
        pageOf(a) - pageOf(b)
    )
    .map((sheet) => ({
      value: sheet.id(),
      label: sheetLabel(sheet),
      isDisabled: sheet.attrs.locked === true,
    }));
}

export type AttachmentChoices = {
  /** "Not attached" first, then every sheet; locked sheets are disabled. */
  options: SheetOption[];
  /** Id of the sheet the node is attached to, "" when it is not attached. */
  current: string;
  /** Why the node can't be re-attached, if it can't. */
  reason: string | undefined;
};

/** The sheet choices for a node, shared by the Inspector select and the "Attach to sheet" menu row. */
export function buildAttachmentChoices(
  ornate: CogniteOrnate,
  node: Konva.Node,
  canEdit: boolean
): AttachmentChoices {
  const index = buildNodeIndex(ornate);
  const current = attachmentSheet(node, index)?.id() ?? "";
  const sheets: Konva.Node[] = [];
  for (const nodes of index.values()) {
    const sheet = nodes.find((n) => n.attrs.type === "FILE_URL");
    if (sheet) sheets.push(sheet);
  }
  const options: SheetOption[] = [
    { value: "", label: "Not attached", isDisabled: false },
    ...sheetOptions(sheets),
  ];
  const reason =
    attachmentDisabledReason(node, index) ??
    (!canEdit || ornate.readOnly ? "View only" : undefined);
  return { options, current, reason };
}
