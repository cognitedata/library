import { ornateAttrsToAnnotationFileURLConfig } from "@/Blueprint/pages/blueprintPage.utils";
import {
  canonicalDiagramAnnotationId,
  getSuppressedDiagramAnnotationIdsForFile,
} from "@/Blueprint/utils/annotation-canvas";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import { fileUrlNodeHasPdfContent } from "@/ornate/file-url-hydration";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { LOCKED_REASON, type NodeIndex, buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import type { GetAnnotationsOptions } from "@/ornate/shapes/file-url/cdf";
import { type OrnateFileURLConfig, isFileUrlLoadInFlight } from "@/ornate/shapes/file-url/file-url";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { CogniteClient } from "@cognite/sdk";
import type Konva from "konva";

import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate/ornate";
import { applySheetAnnotationDiff } from "./annotation-apply";
import {
  annotationDiffGroups,
  canvasNodeIds,
  diffSheetAnnotations,
  filterAnnotationDiff,
  indexDiagramBoxesBySheet,
  isEmptyAnnotationDiff,
} from "./annotation-diff";
import { type AnnotationStore, createAnnotationStore } from "./annotation-store";
import { SHEET_CHANGED_MESSAGE, readSheetIdentity, sameSheetIdentity } from "./sheet-identity";
import type {
  BlueprintSheet,
  BlueprintUpdateSource,
  PendingSheetUpdate,
  SheetCheckError,
} from "./types";

export const ANNOTATION_UPDATE_SOURCE_ID = "annotations";

/** Why a sheet couldn't be checked; shown after "Couldn't check this sheet." */
export const SHEET_CHECK_MESSAGES = {
  noFile: "It isn't linked to a document in CDF.",
  loading: "It is still loading. Refresh once it has loaded.",
  unreadable: "Its document couldn't be opened.",
  missing: "Its document is no longer in CDF.",
  noAccess: "You don't have access to its annotations in CDF.",
  failed: "Its annotations couldn't be read from CDF. Try again later.",
} as const;

export type FetchAnnotations = (
  config: OrnateFileURLConfig,
  options: GetAnnotationsOptions
) => Promise<OrnateFileAnnotation[]>;

export type FileExists = (reference: { space: string; externalId: string }) => Promise<boolean>;

export type AnnotationSourceReads = {
  fetchAnnotations: FetchAnnotations;
  /** Asked only when CDF has no annotations for a file whose sheets have some. */
  fileExists: FileExists;
  /** Remembers what was read so changes can be found again without CDF. Made when left out. */
  store?: AnnotationStore;
};

/** Whether the file node is still in CDF. */
export function cdfFileExists(sdk: CogniteClient): FileExists {
  return async ({ space, externalId }) => {
    const response = await withDmsLeafRetry("annotation updates: file lookup", () =>
      sdk.instances.retrieve({ items: [{ instanceType: "node", space, externalId }] })
    );
    return (response.items ?? []).length > 0;
  };
}

function errorStatus(error: unknown): number | undefined {
  if (typeof error !== "object" || error === null) return undefined;
  if ("status" in error && typeof error.status === "number") return error.status;
  if ("code" in error && typeof error.code === "number") return error.code;
  return undefined;
}

export function describeAnnotationReadError(error: unknown): string {
  const status = errorStatus(error);
  return status === 401 || status === 403
    ? SHEET_CHECK_MESSAGES.noAccess
    : SHEET_CHECK_MESSAGES.failed;
}

function unreadableReason(sheet: BlueprintSheet): string | undefined {
  if (isFileUrlLoadInFlight(sheet.node)) return SHEET_CHECK_MESSAGES.loading;
  if (!fileUrlNodeHasPdfContent(sheet.node)) return SHEET_CHECK_MESSAGES.unreadable;
  return undefined;
}

type SheetDiffContext = {
  ornate: CogniteOrnate;
  blueprint: BlueprintDefinition | undefined;
  sheet: BlueprintSheet;
  /** The sheet's file's annotations in CDF, with this sheet's annotation ids. */
  annotations: readonly OrnateFileAnnotation[];
  boxes: readonly Konva.Node[];
  canvasIds: ReadonlySet<string>;
  frozen: NodeIndex;
};

/** What differs on one sheet, as a change the Updates tab can list and apply row by row. */
function sheetChange({
  ornate,
  blueprint,
  sheet,
  annotations,
  boxes,
  canvasIds,
  frozen,
}: SheetDiffContext): PendingSheetUpdate | undefined {
  const diff = diffSheetAnnotations({
    sheet: sheet.node,
    annotations,
    boxes,
    suppressed: getSuppressedDiagramAnnotationIdsForFile(blueprint, sheet.id, ornate.stage),
    canvasIds,
  });
  if (isEmptyAnnotationDiff(diff)) return undefined;
  // A locked sheet blocks all its changes; otherwise only the changes to locked boxes are blocked.
  const lockedIds = isNodeFrozen(sheet.node, frozen)
    ? new Set<string>()
    : new Set(boxes.filter((box) => isNodeFrozen(box, frozen)).map(konvaNodeRuleKey));
  const checked = readSheetIdentity(sheet.node);
  return {
    sourceId: ANNOTATION_UPDATE_SOURCE_ID,
    sheetId: sheet.id,
    groups: annotationDiffGroups(diff, sheet.id, {
      sheet: sheet.node,
      mainLayer: ornate.layers.main,
      lockedIds,
      lockedReason: LOCKED_REASON,
    }),
    apply: (context, accepted) =>
      sheet.node.getStage() === context.ornate.stage &&
      sameSheetIdentity(checked, readSheetIdentity(sheet.node))
        ? applySheetAnnotationDiff(
            context,
            sheet.id,
            filterAnnotationDiff(diff, sheet.id, accepted)
          )
        : {
            touchedKeys: [],
            removedKeys: [],
            linkChanges: [],
            skippedReason: SHEET_CHANGED_MESSAGE,
          },
  };
}

/**
 * Compares each sheet's diagram annotation boxes with its file's annotations in CDF, read fresh
 * (one file at a time, through the annotation fetch lock). Sheets that share a file (the pages of
 * a split document) share one read. `rediff` compares again with what that read returned.
 */
export function createAnnotationUpdateSource({
  fetchAnnotations,
  fileExists,
  store = createAnnotationStore(fetchAnnotations),
}: AnnotationSourceReads): BlueprintUpdateSource {
  /** Sheets the last check could not read: their remembered annotations say nothing. */
  const unchecked = new Set<string>();
  return {
    id: ANNOTATION_UPDATE_SOURCE_ID,
    historyLabel: HISTORY_LABELS.updateAnnotations,
    detect: async ({ ornate, blueprint, sheets, signal }) => {
      const changes: PendingSheetUpdate[] = [];
      const errors: SheetCheckError[] = [];
      for (const sheet of sheets) unchecked.delete(sheet.id);
      const fail = (sheet: BlueprintSheet, message: string) => {
        unchecked.add(sheet.id);
        errors.push({ sourceId: ANNOTATION_UPDATE_SOURCE_ID, sheetId: sheet.id, message });
      };

      const files = new Map<string, { config: OrnateFileURLConfig; sheets: BlueprintSheet[] }>();
      for (const sheet of sheets) {
        const config = ornateAttrsToAnnotationFileURLConfig(sheet.node.getAttrs());
        const reference = config?.fileReference;
        if (!config || !reference) {
          fail(sheet, SHEET_CHECK_MESSAGES.noFile);
          continue;
        }
        const reason = unreadableReason(sheet);
        if (reason) {
          fail(sheet, reason);
          continue;
        }
        const key = `${reference.space}:${reference.externalId}`;
        const file = files.get(key);
        if (file) file.sheets.push(sheet);
        else files.set(key, { config, sheets: [sheet] });
      }

      for (const { config, sheets: fileSheets } of files.values()) {
        if (signal.aborted) break;
        const mainLayer = ornate.layers.main;
        let annotations: OrnateFileAnnotation[];
        let boxesBySheet: Map<string, Konva.Node[]>;
        try {
          annotations = await store.fetch(config, { fresh: true, signal });
          if (signal.aborted) break;
          boxesBySheet = indexDiagramBoxesBySheet(mainLayer);
          const hasBoxes = fileSheets.some((sheet) => boxesBySheet.has(sheet.id));
          // A file that is gone from CDF has no annotations either: that is not "all removed".
          if (annotations.length === 0 && hasBoxes && config.fileReference) {
            if (!(await fileExists(config.fileReference))) {
              for (const sheet of fileSheets) fail(sheet, SHEET_CHECK_MESSAGES.missing);
              continue;
            }
            if (signal.aborted) break;
          }
        } catch (error) {
          if (signal.aborted) break;
          for (const sheet of fileSheets) fail(sheet, describeAnnotationReadError(error));
          continue;
        }

        const canvasIds = canvasNodeIds(mainLayer);
        const frozen = buildNodeIndex(ornate);
        const edges = annotations.map((annotation) => ({
          edgeId: canonicalDiagramAnnotationId(annotation.id, config.id),
          annotation,
        }));
        for (const sheet of fileSheets) {
          if (!sheet.node.getStage()) continue;
          const change = sheetChange({
            ornate,
            blueprint,
            sheet,
            annotations: edges.map(({ edgeId, annotation }) => ({
              ...annotation,
              id: `${sheet.id}-${edgeId}`,
            })),
            boxes: boxesBySheet.get(sheet.id) ?? [],
            canvasIds,
            frozen,
          });
          if (change) changes.push(change);
        }
      }
      return { changes, errors };
    },
    rediff: ({ ornate, blueprint, sheets }) => {
      const changes: PendingSheetUpdate[] = [];
      const mainLayer = ornate.layers.main;
      const boxesBySheet = indexDiagramBoxesBySheet(mainLayer);
      const canvasIds = canvasNodeIds(mainLayer);
      const frozen = buildNodeIndex(ornate);
      for (const sheet of sheets) {
        if (unchecked.has(sheet.id) || !sheet.node.getStage() || unreadableReason(sheet)) continue;
        const reference = ornateAttrsToAnnotationFileURLConfig(
          sheet.node.getAttrs()
        )?.fileReference;
        const annotations = reference ? store.recall(reference, sheet.id) : undefined;
        if (!annotations) continue;
        const change = sheetChange({
          ornate,
          blueprint,
          sheet,
          annotations,
          boxes: boxesBySheet.get(sheet.id) ?? [],
          canvasIds,
          frozen,
        });
        if (change) changes.push(change);
      }
      return { changes, errors: [] };
    },
  };
}
