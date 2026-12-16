import type { CogniteOrnate } from "@/ornate/ornate";
import { isSplitPage } from "@/ornate/split-pages";
import type Konva from "konva";

import type { BlueprintSheet, UpdateScope } from "./types";

function textAttr(node: Konva.Node, attr: string): string {
  const value: unknown = node.getAttr(attr);
  return typeof value === "string" ? value.trim() : "";
}

/** The sheet's file name, with its page when the document has more than one. */
export function sheetLabel(node: Konva.Node): string {
  const reference: unknown = node.getAttr("fileReference");
  const externalId =
    typeof reference === "object" &&
    reference !== null &&
    "externalId" in reference &&
    typeof reference.externalId === "string"
      ? reference.externalId
      : "";
  const name = textAttr(node, "fileName") || externalId || "Untitled sheet";
  const page = Number(node.getAttr("pageNumber")) || 1;
  const multiPage = Number(node.getAttr("PDFMaxPages")) > 1 || isSplitPage(node);
  return multiPage ? `${name} (page ${page})` : name;
}

/** The blueprint's sheets in canvas order, or only the sheet `scope` names. */
export function listBlueprintSheets(
  ornate: CogniteOrnate,
  scope: UpdateScope = {}
): BlueprintSheet[] {
  const sheets: BlueprintSheet[] = [];
  const seen = new Set<string>();
  // `getAttr("type")` would answer Konva's node type ("Group"), not the attribute.
  for (const node of ornate.layers.main.find(
    (candidate: Konva.Node) => candidate.attrs.type === "FILE_URL"
  )) {
    const id = node.id();
    if (!id || seen.has(id)) continue;
    if (scope.sheetId !== undefined && id !== scope.sheetId) continue;
    seen.add(id);
    sheets.push({ id, node, label: sheetLabel(node) });
  }
  return sheets;
}
