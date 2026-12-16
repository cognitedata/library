import { ornateAttrsToAnnotationFileURLConfig } from "@/Blueprint/pages/blueprintPage.utils";
import {
  type SourceVersion,
  ensureSheetCopy,
  latestSource,
  newerUpload,
  readSource,
} from "@/Blueprint/service/sheet-copy.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { getSuppressedDiagramAnnotationIdsForFile } from "@/Blueprint/utils/annotation-canvas";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { LOCKED_REASON, buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import { sheetCopiesEnabled } from "@/ornate/shapes/file-url/sheet-copy-view";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";
import type Konva from "konva";

import { applySheetAnnotationDiff } from "./annotation-apply";
import {
  annotationDiffGroups,
  canvasNodeIds,
  diffSheetAnnotations,
  filterAnnotationDiff,
  indexDiagramBoxesBySheet,
} from "./annotation-diff";
import {
  ANNOTATION_UPDATE_SOURCE_ID,
  type FetchAnnotations,
  SHEET_CHECK_MESSAGES,
} from "./annotation-source";
import type {
  BlueprintSheet,
  BlueprintUpdateSource,
  PendingSheetUpdate,
  SourceCheckResult,
  UpdateChangeGroup,
} from "./types";

export const VERSION_CHECK_FAILED_MESSAGE = "Couldn't check for a new version of this document.";

const SOURCE_ID = "file-version";

/** What the check found out about a sheet's document: kept so the sheet's change can be rebuilt. */
type NewVersion = {
  /** The document the sheet showed when it was checked, and the version it pinned. */
  before: InstanceReference;
  version: string;
  next: SourceVersion;
  /** The new version's annotations once read; cleared when the read failed. */
  read?: Promise<OrnateFileAnnotation[]>;
  annotations?: OrnateFileAnnotation[];
  target?: InstanceReference;
};

const versionKeyOf = (next: SourceVersion) =>
  JSON.stringify([next.reference.externalId, next.version]);

function stillOnVersion(node: Konva.Node, found: NewVersion): boolean {
  return (
    node.attrs.fileReference?.externalId === found.before.externalId &&
    node.attrs.fileReference?.space === found.before.space &&
    (node.attrs.sheetSourceVersion ?? found.version) === found.version
  );
}

export function createFileVersionSource(
  client: CogniteClient,
  fetchAnnotations: FetchAnnotations,
  notify: () => void
): BlueprintUpdateSource {
  const known = new Map<string, NewVersion>();

  /** Reads the new version's annotations once; a failed read is tried again next time. */
  const readAnnotations = (
    node: Konva.Node,
    found: NewVersion,
    signal: AbortSignal
  ): Promise<OrnateFileAnnotation[]> => {
    const config = ornateAttrsToAnnotationFileURLConfig(node.attrs);
    if (!config) return Promise.reject(new Error("The sheet has no document"));
    found.read ??= (async () => {
      const fresh = await fetchAnnotations(
        { ...config, fileReference: found.next.reference },
        { fresh: true, signal }
      );
      if ((await readSource(client, found.next.reference))?.version !== found.next.version)
        throw new Error("The source changed while checking its annotations");
      found.annotations = fresh;
      return fresh;
    })().catch((error: unknown) => {
      found.read = undefined;
      throw error;
    });
    return found.read;
  };

  /** The version row, then the annotation changes against the new version when it is read. */
  const groupsFor = (
    ornate: CogniteOrnate,
    blueprint: BlueprintDefinition | undefined,
    sheet: BlueprintSheet,
    found: NewVersion
  ): UpdateChangeGroup[] => {
    const versionKey = versionKeyOf(found.next);
    const groups: UpdateChangeGroup[] = [
      {
        id: "version",
        label: "New document version",
        rows: [
          {
            key: versionKey,
            kind: "version",
            title: found.next.name,
            detail: found.next.uploadedTime,
          },
        ],
      },
    ];
    if (!found.annotations) return groups;
    const layer = ornate.layers.main;
    const boxes = indexDiagramBoxesBySheet(layer).get(sheet.id) ?? [];
    const diff = diffSheetAnnotations({
      sheet: sheet.node,
      annotations: found.annotations,
      boxes,
      suppressed: getSuppressedDiagramAnnotationIdsForFile(blueprint, sheet.id, ornate.stage),
      canvasIds: canvasNodeIds(layer),
    });
    const frozen = buildNodeIndex(ornate);
    return [
      ...groups,
      ...annotationDiffGroups(diff, sheet.id, {
        sheet: sheet.node,
        mainLayer: layer,
        lockedIds: new Set(boxes.filter((box) => isNodeFrozen(box, frozen)).map(konvaNodeRuleKey)),
        lockedReason: LOCKED_REASON,
        dependsOn: versionKey,
      }),
    ];
  };

  const changeFor = (
    ornate: CogniteOrnate,
    blueprint: BlueprintDefinition | undefined,
    sheet: BlueprintSheet,
    found: NewVersion
  ): PendingSheetUpdate => {
    const { id, node } = sheet;
    const { next } = found;
    return {
      sheetId: id,
      sourceId: SOURCE_ID,
      groups: groupsFor(ornate, blueprint, sheet, found),
      afterDocument: {
        fileReference: next.reference,
        fileId: next.fileId,
        fileName: next.name,
      },
      preview: async (signal) => {
        await readAnnotations(node, found, signal);
        return groupsFor(ornate, blueprint, sheet, found);
      },
      prepare: async () => {
        try {
          found.target = await ensureSheetCopy(client, next);
        } catch (error) {
          createLogger("sheet copies").warn(
            "Using the source because its copy could not be saved",
            error
          );
        }
      },
      apply: (context, accepted) => {
        if (accepted && !accepted.has(versionKeyOf(next)))
          return { touchedKeys: [], removedKeys: [], linkChanges: [] };
        const { annotations } = found;
        if (!annotations) throw new Error("File version could not be prepared");
        if (
          node.getStage() !== context.ornate.stage ||
          context.ornate.readOnly ||
          !stillOnVersion(node, found) ||
          isNodeFrozen(node, buildNodeIndex(context.ornate))
        )
          return { touchedKeys: [], removedKeys: [], linkChanges: [] };
        const layer = context.ornate.layers.main;
        const diff = diffSheetAnnotations({
          sheet: node,
          annotations,
          boxes: indexDiagramBoxesBySheet(layer).get(id) ?? [],
          suppressed: getSuppressedDiagramAnnotationIdsForFile(
            context.blueprint,
            id,
            context.ornate.stage
          ),
          canvasIds: canvasNodeIds(layer),
        });
        node.setAttrs({
          fileReference: next.reference,
          fileId: next.fileId,
          fileName: next.name,
          sheetSourceVersion: next.version,
          sheetCopyReference: found.target,
        });
        const changes = applySheetAnnotationDiff(
          context,
          id,
          filterAnnotationDiff(diff, id, accepted)
        );
        return { ...changes, touchedKeys: [id, ...changes.touchedKeys] };
      },
    };
  };

  return {
    id: SOURCE_ID,
    historyLabel: HISTORY_LABELS.updateFileVersion,
    detect: async ({ ornate, blueprint, sheets, signal }) => {
      const skipChecks: NonNullable<SourceCheckResult["skipChecks"]> = [];
      const skipAnnotations = (sheetId: string) =>
        skipChecks.push({ sheetId, sourceId: ANNOTATION_UPDATE_SOURCE_ID });
      const result: SourceCheckResult = { changes: [], errors: [], skipChecks };
      for (const sheet of sheets) known.delete(sheet.id);
      if (!(await sheetCopiesEnabled(client))) return result;
      for (const sheet of sheets) {
        const { id, node } = sheet;
        if (signal.aborted) break;
        const config = ornateAttrsToAnnotationFileURLConfig(node.attrs);
        if (!config?.fileReference) continue;
        const before = config.fileReference;
        try {
          const current = await readSource(client, before);
          if (signal.aborted) break;
          if (!current) {
            if (node.attrs.sheetCopyReference) {
              skipAnnotations(id);
              result.errors.push({
                sheetId: id,
                sourceId: SOURCE_ID,
                message: SHEET_CHECK_MESSAGES.missing,
              });
              notify();
            }
            continue;
          }
          const version = node.attrs.sheetSourceVersion ?? current.version;
          const next = await latestSource(client, current);
          if (next.reference.externalId === before.externalId && !newerUpload(next, version))
            continue;
          skipAnnotations(id);
          const found: NewVersion = { before, version, next };
          known.set(id, found);
          result.changes.push(changeFor(ornate, blueprint, sheet, found));
        } catch {
          // Annotations are still checked on their own: only a newer version replaces them.
          if (!signal.aborted) {
            result.errors.push({
              sheetId: id,
              sourceId: SOURCE_ID,
              message: VERSION_CHECK_FAILED_MESSAGE,
            });
          }
        }
      }
      return result;
    },
    rediff: ({ ornate, blueprint, sheets }) => {
      const result: SourceCheckResult = { changes: [], errors: [], skipChecks: [] };
      for (const sheet of sheets) {
        const found = known.get(sheet.id);
        if (!found || !stillOnVersion(sheet.node, found)) continue;
        result.skipChecks?.push({ sheetId: sheet.id, sourceId: ANNOTATION_UPDATE_SOURCE_ID });
        result.changes.push(changeFor(ornate, blueprint, sheet, found));
      }
      return result;
    },
  };
}
