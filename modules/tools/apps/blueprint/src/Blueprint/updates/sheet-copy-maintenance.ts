import { ornateAttrsToAnnotationFileURLConfig } from "@/Blueprint/pages/blueprintPage.utils";
import {
  ensureSheetCopy,
  readSource,
  sheetCopiesDenied,
} from "@/Blueprint/service/sheet-copy.service";
import type { CogniteOrnate } from "@/ornate/ornate";
import { pinDisplayedVersion } from "@/ornate/shapes/file-url/file-url";
import { sheetCopiesEnabled } from "@/ornate/shapes/file-url/sheet-copy-view";
import { getHttpStatus } from "@/utils/cdf/dms-concurrency";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";
import type Konva from "konva";
import { listBlueprintSheets, sheetLabel } from "./sheets";
import type { BlueprintSheet } from "./types";

const log = createLogger("sheet-copies");

export const REMOVED_SOURCE_NOTICE = "Original document removed from CDF; using the saved copy";
export const COPIES_DENIED_NOTICE = {
  title: "Sheet copies could not be saved",
  message:
    "You need write access to files in this project to keep a saved copy of each document. The blueprint still works with the original files.",
};
const shown = new Set<string>();

/** Wait before looking again at sheets skipped for a passing reason, and how often to do so. */
export const SHEET_COPY_RETRY_MS = 2000;
export const SHEET_COPY_MAX_RETRIES = 30;

function sameFileReference(
  current: { space?: unknown; externalId?: unknown } | undefined,
  ref: { space: string; externalId: string }
): boolean {
  return current?.space === ref.space && current?.externalId === ref.externalId;
}

/** Sheets that have a source file reference but no saved copy yet (for checks and diagnostics). */
export function listSheetsMissingCopy(sheets: BlueprintSheet[]): BlueprintSheet[] {
  return sheets.filter(
    ({ node }) =>
      !node.attrs.sheetCopyReference &&
      ornateAttrsToAnnotationFileURLConfig(node.attrs)?.fileReference
  );
}

export function notifyRemovedOnce(key: string, notify: () => void) {
  if (shown.has(key)) return;
  shown.add(key);
  try {
    if (sessionStorage.getItem(key)) return;
    sessionStorage.setItem(key, "1");
  } catch {
    /* Storage is optional. */
  }
  notify();
}

export function maintainSheetCopies(
  client: CogniteClient,
  ornate: CogniteOrnate,
  canEdit: boolean,
  notify: () => void,
  notifyDenied?: () => void
) {
  let active = true;
  let listening = false;
  let deniedShown = false;
  const seen = new WeakSet<Konva.Node>();
  let retries = 0;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  /**
   * A sheet skipped for a passing reason (the canvas was read-only for a moment, or the node was
   * not attached yet) is looked at again shortly; marking it seen for good once left most pages
   * of a split sheet without a copy.
   */
  const retryLater = (node: Konva.Node) => {
    seen.delete(node);
    if (!active || retryTimer || retries >= SHEET_COPY_MAX_RETRIES) return;
    retries++;
    retryTimer = setTimeout(() => {
      retryTimer = undefined;
      if (active) scan();
    }, SHEET_COPY_RETRY_MS);
  };
  const inspect = async (node: Konva.Node) => {
    if (seen.has(node) || (!canEdit && !node.attrs.sheetCopyReference)) return;
    if (!node.attrs.sheetCopyReference && sheetCopiesDenied(client)) return;
    const ref = ornateAttrsToAnnotationFileURLConfig(node.attrs)?.fileReference;
    if (!ref) return;
    seen.add(node);
    const label = sheetLabel(node);
    const current = await readSource(client, ref);
    // By value: every export deep-clones node attrs, so the reference object itself changes.
    const sameFile = () => sameFileReference(node.attrs.fileReference, ref);
    const live = () => active && node.getStage() === ornate.stage && sameFile();
    if (!live()) {
      if (active && sameFile()) retryLater(node);
      return;
    }
    if (!current) {
      log.warn("Source file not found; no sheet copy made", {
        sheet: label,
        file: ref.externalId,
        hasCopy: Boolean(node.attrs.sheetCopyReference),
      });
    }
    if (node.attrs.sheetCopyReference) {
      if (!current) notify();
    } else if (
      current &&
      (!node.attrs.sheetSourceVersion || node.attrs.sheetSourceVersion === current.version) &&
      canEdit
    ) {
      if (ornate.readOnly) {
        retryLater(node);
        return;
      }
      const copy = await ensureSheetCopy(client, current);
      if (node.attrs.sheetCopyReference) return;
      if (!live() || ornate.readOnly) {
        if (active && sameFile()) retryLater(node);
        return;
      }
      pinDisplayedVersion(node, current.version, copy);
      ornate.history.adoptSystemAttrs(node, ["sheetSourceVersion", "sheetCopyReference"]);
      ornate.emitSaveEvent();
    }
  };
  const run = (node: Konva.Node) =>
    void inspect(node).catch((error: unknown) => {
      // The sheet keeps drawing from its original file.
      const status = getHttpStatus(error);
      log.warn("Sheet copy not saved", {
        sheet: sheetLabel(node),
        file: node.attrs.fileReference?.externalId,
        reason: error instanceof Error ? error.message : String(error),
        status,
      });
      if ((status === 401 || status === 403) && !deniedShown) {
        deniedShown = true;
        notifyDenied?.();
      }
    });
  const scan = () => {
    for (const { node } of listBlueprintSheets(ornate)) run(node);
  };
  const add = (event: { child?: Konva.Node }) => {
    if (event.child?.attrs.type === "FILE_URL") run(event.child);
  };
  void sheetCopiesEnabled(client).then((enabled) => {
    if (!active || !enabled) return;
    ornate.layers.main.on("add.sheetCopies", add);
    ornate.stage.on("fileUrlRasterReady.sheetCopies", scan);
    listening = true;
    scan();
  });
  return () => {
    active = false;
    if (retryTimer) clearTimeout(retryTimer);
    if (!listening) return;
    ornate.layers.main.off("add.sheetCopies", add);
    ornate.stage.off("fileUrlRasterReady.sheetCopies", scan);
  };
}
