import { dispatchRuleEvalStageHydrated } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { LOCKED_REASON, buildNodeIndex, isNodeFrozen } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import { createLogger } from "@/utils/logger";

import { listBlueprintSheets } from "./sheets";
import type {
  AppliedSheetUpdate,
  BlueprintSheet,
  BlueprintUpdateReport,
  BlueprintUpdateSource,
  LinkChange,
  PendingSheetUpdate,
  ShapeRuleGroups,
  SheetCheckError,
  SheetUpdateReport,
  SheetUpdateView,
  UpdateChangeGroup,
  UpdateRow,
  UpdateScope,
} from "./types";

const log = createLogger("blueprint-updates");

export const SHEET_CHECK_FAILED_MESSAGE = "Couldn't check this sheet. Something went wrong.";
export const PREVIEW_FAILED_MESSAGE = "Couldn't read the annotations of the new document version.";

/** Names one change on one sheet: what is remembered when the user declines it. */
export const updateRowId = (sheetId: string, groupId: string, rowKey: string) =>
  `${sheetId}|${groupId}|${rowKey}`;

export type UpdateRowEntry = {
  id: string;
  sheetId: string;
  /** The report's group id: the source's id and the group's. */
  groupId: string;
  groupLabel: string;
  change: PendingSheetUpdate;
  row: UpdateRow;
};

/** Every change of the sheets, one entry each, in sheet and group order. */
export function updateRowEntries(sheets: readonly SheetUpdateReport[]): UpdateRowEntry[] {
  return sheets.flatMap((sheet) =>
    sheet.changes.flatMap((change) =>
      change.groups.flatMap((group) => {
        const groupId = `${change.sourceId}:${group.id}`;
        return group.rows.map((row) => ({
          id: updateRowId(sheet.id, groupId, row.key),
          sheetId: sheet.id,
          groupId,
          groupLabel: group.label,
          change,
          row,
        }));
      })
    )
  );
}

/** `ids` and the changes that follow them (the annotation changes of a new document version). */
export function withFollowingRows(
  sheets: readonly SheetUpdateReport[],
  ids: Iterable<string>
): Set<string> {
  const result = new Set(ids);
  const entries = updateRowEntries(sheets);
  for (const lead of entries) {
    if (!result.has(lead.id)) continue;
    for (const entry of entries) {
      if (entry.change === lead.change && entry.row.dependsOn === lead.row.key) {
        result.add(entry.id);
      }
    }
  }
  return result;
}

const blockGroups = (groups: UpdateChangeGroup[], reason: string): UpdateChangeGroup[] =>
  groups.map((group) => ({
    ...group,
    rows: group.rows.map((row) => ({ ...row, blocked: row.blocked ?? reason })),
  }));

/** Asks every source about the sheets in `scope`, one source at a time. */
export async function checkBlueprintUpdates(
  sources: readonly BlueprintUpdateSource[],
  {
    ornate,
    blueprint,
    scope,
    signal,
  }: {
    ornate: CogniteOrnate;
    blueprint: BlueprintDefinition | undefined;
    scope?: UpdateScope;
    signal: AbortSignal;
  }
): Promise<BlueprintUpdateReport> {
  const sheets = listBlueprintSheets(ornate, scope);
  const changes: PendingSheetUpdate[] = [];
  const errors: SheetCheckError[] = [];
  const skipped = new Map<string, Set<string>>();
  for (const source of sources) {
    if (signal.aborted) break;
    const included = sheets.filter((sheet) => !skipped.get(source.id)?.has(sheet.id));
    try {
      const result = await source.detect({ ornate, blueprint, sheets: included, signal });
      for (const { sourceId, sheetId } of result.skipChecks ?? []) {
        const ids = skipped.get(sourceId) ?? new Set<string>();
        ids.add(sheetId);
        skipped.set(sourceId, ids);
      }
      changes.push(...result.changes);
      errors.push(...result.errors);
    } catch (error) {
      log.warn(`Update source "${source.id}" failed`, error);
      for (const sheet of included) {
        errors.push({
          sourceId: source.id,
          sheetId: sheet.id,
          message: SHEET_CHECK_FAILED_MESSAGE,
        });
      }
    }
  }

  for (const [index, change] of changes.entries()) {
    if (!change.preview || signal.aborted) continue;
    try {
      changes[index] = { ...change, groups: await change.preview(signal) };
    } catch (error) {
      if (signal.aborted) break;
      log.warn(`Previewing "${change.sourceId}" updates of sheet ${change.sheetId} failed`, error);
      errors.push({
        sourceId: change.sourceId,
        sheetId: change.sheetId,
        message: PREVIEW_FAILED_MESSAGE,
      });
    }
  }

  return assembleReport(ornate, sheets, changes, errors, [...skipped].flatMap(skippedChecks));
}

const skippedChecks = ([sourceId, ids]: [string, Set<string>]) =>
  [...ids].map((sheetId) => ({ sourceId, sheetId }));

/** The sheets with changes or errors, with the locked ones blocked as a whole. */
function assembleReport(
  ornate: CogniteOrnate,
  sheets: readonly BlueprintSheet[],
  changes: readonly PendingSheetUpdate[],
  errors: readonly SheetCheckError[],
  skipChecks: BlueprintUpdateReport["skipChecks"]
): BlueprintUpdateReport {
  const frozen = buildNodeIndex(ornate);
  const reports: SheetUpdateReport[] = [];
  for (const sheet of sheets) {
    const locked = isNodeFrozen(sheet.node, frozen);
    const sheetChanges = changes
      .filter((change) => change.sheetId === sheet.id)
      .map((change) =>
        locked ? { ...change, groups: blockGroups(change.groups, LOCKED_REASON) } : change
      );
    const sheetErrors = [
      ...new Set(errors.filter((e) => e.sheetId === sheet.id).map((e) => e.message)),
    ];
    if (sheetChanges.length === 0 && sheetErrors.length === 0) continue;
    const notes = [...new Set(sheetChanges.flatMap((change) => change.notes ?? []))];
    reports.push({
      id: sheet.id,
      label: sheet.label,
      changes: sheetChanges,
      ...(notes.length > 0 ? { notes } : {}),
      groups: sheetChanges.flatMap((change) =>
        change.groups.map((group) => ({ ...group, id: `${change.sourceId}:${group.id}` }))
      ),
      errors: sheetErrors,
      ...(sheetChanges.length > 0 && locked ? { blockedReason: LOCKED_REASON } : {}),
    });
  }
  return {
    sheets: reports,
    checkedSheetCount: sheets.length,
    errors: [...errors],
    skipChecks,
  };
}

/**
 * Finds the changes again from what the sources last read, against the canvas as it is now: no
 * network. What the last check could not read stays reported, and a source that can't look again
 * keeps its last changes.
 */
export function recheckBlueprintUpdates(
  sources: readonly BlueprintUpdateSource[],
  {
    ornate,
    blueprint,
    previous,
  }: {
    ornate: CogniteOrnate;
    blueprint: BlueprintDefinition | undefined;
    previous: BlueprintUpdateReport;
  }
): BlueprintUpdateReport {
  const sheets = listBlueprintSheets(ornate);
  const present = new Set(sheets.map((sheet) => sheet.id));
  const changes: PendingSheetUpdate[] = [];
  const errors = previous.errors.filter((error) => present.has(error.sheetId));
  const skipped = new Map<string, Set<string>>();
  const earlier = previous.sheets
    .flatMap((sheet) => sheet.changes)
    .filter((change) => present.has(change.sheetId));
  for (const source of sources) {
    const included = sheets.filter((sheet) => !skipped.get(source.id)?.has(sheet.id));
    try {
      if (!source.rediff) throw new Error("This source can't look again");
      const result = source.rediff({ ornate, blueprint, sheets: included });
      for (const { sourceId, sheetId } of result.skipChecks ?? []) {
        const ids = skipped.get(sourceId) ?? new Set<string>();
        ids.add(sheetId);
        skipped.set(sourceId, ids);
      }
      changes.push(...result.changes);
      errors.push(...result.errors);
    } catch (error) {
      if (source.rediff) log.warn(`Update source "${source.id}" failed to look again`, error);
      changes.push(...earlier.filter((change) => change.sourceId === source.id));
    }
  }
  return assembleReport(ornate, sheets, changes, errors, [...skipped].flatMap(skippedChecks));
}

/** Sheets whose changes can be applied now. */
export function appliableSheets<T extends SheetUpdateView>(sheets: readonly T[]): T[] {
  return sheets.filter((sheet) => sheet.groups.length > 0 && !sheet.blockedReason);
}

export type AcceptedChange = {
  sheetId: string;
  change: PendingSheetUpdate;
  /** Keys of the rows of `change` to apply. */
  keys: ReadonlySet<string>;
};

/**
 * The changes to apply when the rows in `accepted` (row ids) are accepted: all rows that can be
 * accepted when it is left out. Locked sheets and rows are never included.
 */
export function acceptedChanges(
  sheets: readonly SheetUpdateReport[],
  accepted?: ReadonlySet<string>
): AcceptedChange[] {
  return appliableSheets(sheets).flatMap((sheet) =>
    sheet.changes.flatMap((change) => {
      const keys = new Set<string>();
      for (const group of change.groups) {
        const groupId = `${change.sourceId}:${group.id}`;
        for (const row of group.rows) {
          if (row.blocked) continue;
          if (!accepted || accepted.has(updateRowId(sheet.id, groupId, row.key))) {
            keys.add(row.key);
          }
        }
      }
      return keys.size > 0 ? [{ sheetId: sheet.id, change, keys }] : [];
    })
  );
}

export type AppliedUpdates = {
  /** True when the changes were recorded as their own undo step. */
  recorded: boolean;
  /** Sheets the apply changed (a sheet the canvas no longer matches may need nothing). */
  sheetCount: number;
  /** Sheets whose changes failed part way; what was done is in the undo step. */
  failedSheetCount: number;
  /** Annotation boxes left alone because they, or their sheet, are locked. */
  skippedLockedBoxes: number;
  /** Sheets left alone because they no longer match what was checked. */
  skippedSheetCount: number;
  touchedKeys: string[];
  removedKeys: string[];
  linkChanges: LinkChange[];
};

const NOTHING_APPLIED: AppliedUpdates = {
  recorded: false,
  sheetCount: 0,
  failedSheetCount: 0,
  skippedLockedBoxes: 0,
  skippedSheetCount: 0,
  touchedKeys: [],
  removedKeys: [],
  linkChanges: [],
};

/**
 * Applies the accepted changes of `sheets` (every one that can be, without `accepted`) as one undo
 * step. `commitBlueprint` must update the blueprint
 * the history reads its "after" rule groups from in the same tick: the step is recorded before
 * React re-renders.
 */
export function applyBlueprintUpdates({
  ornate,
  sheets,
  sources,
  accepted,
  getBlueprint,
  commitBlueprint,
}: {
  ornate: CogniteOrnate;
  sheets: readonly SheetUpdateReport[];
  /** Ids of the rows to apply (see `updateRowId`). */
  accepted?: ReadonlySet<string>;
  sources: readonly BlueprintUpdateSource[];
  getBlueprint: () => BlueprintDefinition | undefined;
  commitBlueprint: (update: (blueprint: BlueprintDefinition) => BlueprintDefinition) => void;
}): AppliedUpdates {
  const pending = acceptedChanges(sheets, accepted);
  if (pending.length === 0 || ornate.readOnly) return NOTHING_APPLIED;
  const label =
    new Set(pending.map(({ change }) => change.sourceId)).size > 1
      ? HISTORY_LABELS.applyUpdates
      : (sources.find((source) => pending.some(({ change }) => change.sourceId === source.id))
          ?.historyLabel ?? HISTORY_LABELS.updateAnnotations);
  const { history } = ornate;
  const applied: AppliedSheetUpdate[] = [];
  const changedSheetIds = new Set<string>();
  const failedSheetIds = new Set<string>();
  let recorded = false;
  history.refreshMeta();
  history.beginBatch(label);
  try {
    for (const { change: update, keys } of pending) {
      try {
        const result = update.apply({ ornate, blueprint: getBlueprint() }, keys);
        applied.push(result);
        if (result.touchedKeys.length > 0 || result.removedKeys.length > 0) {
          changedSheetIds.add(update.sheetId);
        }
      } catch (error) {
        log.error(`Applying "${update.sourceId}" updates to sheet ${update.sheetId} failed`, error);
        failedSheetIds.add(update.sheetId);
      }
    }
    if (changedSheetIds.size > 0 || failedSheetIds.size > 0) {
      const updaters = applied.flatMap((result) =>
        result.updateShapeRuleGroups ? [result.updateShapeRuleGroups] : []
      );
      if (updaters.length > 0) {
        commitBlueprint((blueprint) => ({
          ...blueprint,
          shapeRuleGroups: updaters.reduce<ShapeRuleGroups>(
            (groups, update) => update({ ...blueprint, shapeRuleGroups: groups }),
            blueprint.shapeRuleGroups ?? {}
          ),
        }));
      }
      for (const layer of Object.values(ornate.layers)) layer.batchDraw();
      ornate.emitSaveEvent({ history: label });
    }
  } finally {
    recorded = history.endBatch();
  }

  const touchedKeys = applied.flatMap((result) => result.touchedKeys);
  if (touchedKeys.length > 0) dispatchRuleEvalStageHydrated(touchedKeys);
  return {
    recorded,
    sheetCount: changedSheetIds.size,
    failedSheetCount: failedSheetIds.size,
    skippedLockedBoxes: applied.reduce((n, result) => n + (result.skippedLockedBoxes ?? 0), 0),
    skippedSheetCount: applied.filter((result) => result.skippedReason).length,
    touchedKeys,
    removedKeys: applied.flatMap((result) => result.removedKeys),
    linkChanges: applied.flatMap((result) => result.linkChanges),
  };
}
