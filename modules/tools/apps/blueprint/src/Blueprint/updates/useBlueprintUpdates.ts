import { dispatchRuleEvalStageHydrated } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { updatesTabRequestAtom } from "@/Blueprint/Sidebar/state";
import { useServiceContext } from "@/Blueprint/providers/service-context";
import { diagramAnnotationTriplet } from "@/Blueprint/service/app-settings.service";
import {
  activeBlueprintAtom,
  pinnedAssetCardsAtom,
  pinnedTimeSeriesCardsAtom,
} from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { showHistoryStepToast } from "@/Blueprint/utils/toast-history";
import type { useToast } from "@/components/Toast/ToastProvider";
import { useAppConfig } from "@/contexts/app-config-context";
import { onViewportChange } from "@/ornate/canvas-motion";
import { fileUrlNodeHasPdfContent } from "@/ornate/file-url-hydration";
import type { CogniteOrnate } from "@/ornate/ornate";
import { fitScaleForRect, zoomStageLocationForRect } from "@/ornate/ornate-zoom";
import { getAnnotationsFromCDF } from "@/ornate/shapes/file-url/cdf";
import { isFileUrlLoadInFlight } from "@/ornate/shapes/file-url/file-url";
import { createLogger } from "@/utils/logger";
import type Konva from "konva";
import type { MutableRefObject } from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useSetRecoilState } from "recoil";

import {
  SHEET_CHECK_MESSAGES,
  cdfFileExists,
  createAnnotationUpdateSource,
} from "./annotation-source";
import { createAnnotationStore } from "./annotation-store";
import {
  type AppliedUpdates,
  acceptedChanges,
  applyBlueprintUpdates,
  checkBlueprintUpdates,
  recheckBlueprintUpdates,
  updateRowEntries,
  withFollowingRows,
} from "./blueprint-updates";
import { createFileVersionSource } from "./file-version-source";
import { createLinkedRuleGroupTracker, withRuleGroups } from "./link-rule-groups";
import { mergeSheetChecks } from "./report-merge";
import {
  type AfterPage,
  type OverlayBox,
  type ReviewOverlay,
  createReviewOverlay,
} from "./review-overlay";
import {
  COPIES_DENIED_NOTICE,
  REMOVED_SOURCE_NOTICE,
  maintainSheetCopies,
  notifyRemovedOnce,
} from "./sheet-copy-maintenance";
import { SHEET_CHANGED_MESSAGE, lockedBoxesNote } from "./sheet-identity";
import { provideSheetUpdateCheck } from "./sheet-update-check";
import { listBlueprintSheets } from "./sheets";
import type {
  BlueprintUpdateReport,
  BlueprintUpdateSource,
  ShapeRuleGroups,
  UpdateScope,
} from "./types";
import {
  pruneDeclinedUpdates,
  readDeclinedUpdates,
  writeDeclinedUpdates,
} from "./update-notice-storage";
import { type ReviewSheet, reportRowIds, reviewUpdates, unreadRowPrefixes } from "./updates-review";

const log = createLogger("useBlueprintUpdates");

/** Blueprints whose older comments were backfilled this session (once each). */
const commentBackfillStarted = new Set<string>();

type ToastApi = ReturnType<typeof useToast>;

/** How long after the last edit the changes are worked out again. */
const REDIFF_DEBOUNCE_MS = 250;

/** Attributes of a sheet that place its "after" page; a change moves the page along. */
const AFTER_PLACEMENT_ATTRS = [
  "x",
  "y",
  "width",
  "height",
  "scaleX",
  "scaleY",
  "rotation",
] as const;

/**
 * Counts the Updates tab's open requests. Module-wide, not per hook: the request lives in a global
 * atom, and a tab that opens on a second blueprint ignores a request numbered like the stale one
 * it started with.
 */
let tabRequestNonce = 0;

/** Context around a change's box when the view moves to it. */
const FOCUS_CONTEXT = 6;
const FOCUS_MIN_SIZE = 240;

export type UseBlueprintUpdatesOptions = {
  blueprintId: string;
  /** The user can edit this blueprint; viewers get no checks and no entry points. */
  canEdit: boolean;
  /** The blueprint has loaded and hydrated: its sheets and annotation boxes are on the canvas. */
  ready: boolean;
  ornate: CogniteOrnate | undefined;
  /** Latest blueprint for saves; an apply updates it in the same tick. */
  blueprintRef: MutableRefObject<BlueprintDefinition | undefined>;
  /** Where the canvas history reads rule groups from; an apply updates it in the same tick. */
  shapeRuleGroupsRef: MutableRefObject<ShapeRuleGroups | undefined>;
  showToast: ToastApi["showToast"];
  hideToast: ToastApi["hideToast"];
  /** Rule keys of shapes an apply removed (e.g. to close their comment thread). */
  onShapesRemoved?: (shapeKeys: ReadonlySet<string>) => void;
  /** Called when an entry point wants the Updates tab to be seen (e.g. to show a hidden sidebar). */
  onShowUpdates?: () => void;
  /** Defaults to the annotation and file version sources. */
  sources?: readonly BlueprintUpdateSource[];
};

export type SheetView = "before" | "after";

export type BoxPopover = { rowId: string; x: number; y: number };

export type BlueprintUpdates = {
  /** Sheets with changes or problems, with each change as New or Declined. */
  sheets: ReviewSheet[];
  /** Changes nobody has answered yet that can be accepted: the Updates tab's badge. */
  newCount: number;
  /** Whether the blueprint has been checked yet. */
  checked: boolean;
  checking: boolean;
  lastChecked: number | undefined;
  /** The change selected on a sheet or in the tab. */
  selectedRowId: string | undefined;
  /** The Accept / Decline popover of a clicked box. */
  popover: BoxPopover | undefined;
  sheetViews: Readonly<Record<string, SheetView>>;
  /** Applies the changes right away, as one undo step. */
  accept: (rowIds: Iterable<string>) => Promise<void>;
  /** Moves the changes to Declined; nothing on the sheets changes. */
  decline: (rowIds: Iterable<string>) => void;
  acceptSheet: (sheetId: string) => Promise<void>;
  declineSheet: (sheetId: string) => void;
  acceptAll: () => Promise<void>;
  declineAll: () => void;
  /** Checks CDF again. */
  refresh: () => Promise<void>;
  /** Opens the Updates tab (scrolled to a sheet) and checks again. Editors only. */
  review: (scope?: UpdateScope) => void;
  /** The tab tells whether it is showing: the highlights are on the sheets only then. */
  setTabOpen: (open: boolean) => void;
  hoverRow: (rowId: string | undefined) => void;
  selectRow: (rowId: string | undefined) => void;
  /** Selects the change and moves the view to it. */
  focusRow: (rowId: string) => void;
  focusSheet: (sheetId: string) => void;
  setSheetView: (sheetId: string, view: SheetView) => void;
  closePopover: () => void;
};

const countSheets = (n: number) => `${n.toLocaleString()} sheet${n === 1 ? "" : "s"}`;

const AFTER_ATTRS = [
  "x",
  "y",
  "width",
  "height",
  "scaleX",
  "scaleY",
  "rotation",
  "pageNumber",
  "mimeType",
] as const;

/**
 * Updates from CDF for the open blueprint: the check on every open (editors, after load) and on
 * Refresh, the changes found as New or Declined, accepting a change (applied right away as one
 * undo step, see `applyBlueprintUpdates`), and the highlights on the sheets while the Updates tab
 * is open. Edits, undo and redo work the changes out again from what the check read.
 */
export function useBlueprintUpdates(options: UseBlueprintUpdatesOptions): BlueprintUpdates {
  const { blueprintId, canEdit, ready, ornate, blueprintRef, shapeRuleGroupsRef } = options;
  const { client, blueprintService } = useServiceContext();
  const { config } = useAppConfig();
  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  const setPinnedCards = useSetRecoilState(pinnedAssetCardsAtom);
  const setPinnedTsCards = useSetRecoilState(pinnedTimeSeriesCardsAtom);
  const setTabRequest = useSetRecoilState(updatesTabRequestAtom);

  const optionsRef = useRef(options);
  optionsRef.current = options;
  const removedNotice = useCallback(
    () =>
      notifyRemovedOnce(`bp_removed_source_${client.project}_${blueprintId}`, () =>
        optionsRef.current.showToast({ title: REMOVED_SOURCE_NOTICE, variant: "info" })
      ),
    [client, blueprintId]
  );
  const deniedNotice = useCallback(
    () =>
      notifyRemovedOnce(`bp_copies_denied_${client.project}`, () =>
        optionsRef.current.showToast({
          ...COPIES_DENIED_NOTICE,
          variant: "warning",
          dedupeKey: "sheet-copies-denied",
        })
      ),
    [client]
  );
  const customSources = options.sources !== undefined;
  useEffect(() => {
    if (!customSources && ornate && ready)
      return maintainSheetCopies(client, ornate, canEdit, removedNotice, deniedNotice);
  }, [customSources, client, ornate, ready, canEdit, removedNotice, deniedNotice]);
  useEffect(() => {
    const blueprint = blueprintRef.current;
    if (!canEdit || !ready || !blueprint) return;
    const key = `${client.project}:${blueprintId}`;
    if (commentBackfillStarted.has(key)) return;
    commentBackfillStarted.add(key);
    Promise.resolve(blueprintService?.backfillCommentContext?.(blueprintId, blueprint)).catch(
      (error: unknown) => log.warn("Could not save context on older comments", error)
    );
  }, [canEdit, ready, client, blueprintId, blueprintService, blueprintRef]);
  const defaultSources = useMemo(() => {
    const store = createAnnotationStore(
      getAnnotationsFromCDF(client, diagramAnnotationTriplet(config))
    );
    return [
      createFileVersionSource(client, store.fetch, removedNotice),
      createAnnotationUpdateSource({
        fetchAnnotations: store.fetch,
        fileExists: cdfFileExists(client),
        store,
      }),
    ];
  }, [client, config, removedNotice]);
  // Callbacks and sources are read when used, so a new identity never restarts a check.
  const latestRef = useRef({ ...options, sources: options.sources ?? defaultSources });
  latestRef.current = { ...options, sources: options.sources ?? defaultSources };

  const [report, setReportState] = useState<BlueprintUpdateReport>();
  const reportRef = useRef<BlueprintUpdateReport>();
  const [checking, setChecking] = useState(false);
  const [lastChecked, setLastChecked] = useState<number>();
  const [declined, setDeclinedState] = useState<ReadonlySet<string>>(() =>
    readDeclinedUpdates(client.project, blueprintId)
  );
  const declinedRef = useRef(declined);
  const [tabOpen, setTabOpenState] = useState(false);
  const [hoveredRowId, setHoveredRowId] = useState<string>();
  const [selectedRowId, setSelectedRowId] = useState<string>();
  const [popover, setPopover] = useState<BoxPopover>();
  const [sheetViews, setSheetViews] = useState<Readonly<Record<string, SheetView>>>({});

  const checkRef = useRef<AbortController>();
  const checkSeqRef = useRef(0);
  const applyRef = useRef<AbortController>();
  const applyingRef = useRef(false);
  const startedRef = useRef(false);
  const editedDuringCheckRef = useRef(false);
  /** Sheets the last check listed; a sheet that appears later is checked on its own. */
  const checkedSheetIdsRef = useRef<ReadonlySet<string>>(new Set());
  /** Counts the full checks that replaced the report, whose changes are new, unprepared objects. */
  const reportEpochRef = useRef(0);
  const rediffTimerRef = useRef<ReturnType<typeof setTimeout>>();
  const unbindAppliedToastRef = useRef<() => void>();
  const overlayRef = useRef<ReviewOverlay>();
  const [linkTracker] = useState(createLinkedRuleGroupTracker);

  const setReport = useCallback((next: BlueprintUpdateReport | undefined) => {
    reportRef.current = next;
    setReportState(next);
  }, []);

  const setDeclined = useCallback(
    (next: ReadonlySet<string>) => {
      declinedRef.current = next;
      setDeclinedState(next);
      writeDeclinedUpdates(client.project, blueprintId, next);
    },
    [client, blueprintId]
  );

  const commitBlueprint = useCallback(
    (update: (blueprint: BlueprintDefinition) => BlueprintDefinition) => {
      const current = blueprintRef.current;
      if (current) {
        const next = update(current);
        blueprintRef.current = next;
        shapeRuleGroupsRef.current = next.shapeRuleGroups;
      }
      setBlueprint((prev) => (prev ? update(prev) : prev));
    },
    [blueprintRef, shapeRuleGroupsRef, setBlueprint]
  );

  /** Works the changes out again from what the last check read: no network. */
  const rediff = useCallback(() => {
    const viewer = latestRef.current.ornate;
    const previous = reportRef.current;
    if (!viewer || !previous) return;
    if (checkRef.current) {
      editedDuringCheckRef.current = true;
      return;
    }
    try {
      setReport(
        recheckBlueprintUpdates(latestRef.current.sources, {
          ornate: viewer,
          blueprint: blueprintRef.current,
          previous,
        })
      );
    } catch (error) {
      log.warn("Working out the updates again failed", error);
    }
  }, [blueprintRef, setReport]);

  /** Asks every source about every sheet. Resolves undefined when a newer check cancelled this one. */
  const runCheck = useCallback(async (): Promise<BlueprintUpdateReport | undefined> => {
    const viewer = latestRef.current.ornate;
    checkRef.current?.abort();
    if (!viewer) return undefined;
    const controller = new AbortController();
    checkRef.current = controller;
    editedDuringCheckRef.current = false;
    const listed = new Set(listBlueprintSheets(viewer).map((sheet) => sheet.id));
    try {
      const next = await checkBlueprintUpdates(latestRef.current.sources, {
        ornate: viewer,
        blueprint: blueprintRef.current,
        signal: controller.signal,
      });
      if (controller.signal.aborted) return undefined;
      checkedSheetIdsRef.current = listed;
      return next;
    } finally {
      if (checkRef.current === controller) checkRef.current = undefined;
    }
  }, [blueprintRef]);

  /**
   * The sheets the last check did not cover that can be read now: sheets added since, and sheets
   * that were still loading then, once they have loaded.
   */
  const pendingSheets = useCallback((viewer: CogniteOrnate) => {
    const previous = reportRef.current;
    if (!previous) return { open: [], pending: [] };
    const stillLoading = new Set(
      previous.errors
        .filter((error) => error.message === SHEET_CHECK_MESSAGES.loading)
        .map((error) => error.sheetId)
    );
    const open = listBlueprintSheets(viewer);
    const pending = open.filter(
      ({ id, node }) =>
        (!checkedSheetIdsRef.current.has(id) || stillLoading.has(id)) &&
        !isFileUrlLoadInFlight(node) &&
        fileUrlNodeHasPdfContent(node)
    );
    return { open, pending };
  }, []);

  /** Checks the sheets from `pendingSheets`; only those are read from CDF. */
  const checkNewSheets = useCallback(async () => {
    const { ornate: viewer, canEdit: allowed } = latestRef.current;
    if (!viewer || !reportRef.current || !allowed || checkRef.current || applyingRef.current)
      return;
    const { open, pending } = pendingSheets(viewer);
    if (pending.length === 0) return;
    const controller = new AbortController();
    checkRef.current = controller;
    editedDuringCheckRef.current = false;
    try {
      const parts: BlueprintUpdateReport[] = [];
      for (const { id } of pending) {
        const part = await checkBlueprintUpdates(latestRef.current.sources, {
          ornate: viewer,
          blueprint: blueprintRef.current,
          scope: { sheetId: id },
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        parts.push(part);
      }
      const base = reportRef.current;
      if (!base) return;
      const ids = pending.map((sheet) => sheet.id);
      checkedSheetIdsRef.current = new Set([...checkedSheetIdsRef.current, ...ids]);
      setReport(
        mergeSheetChecks(
          base,
          ids,
          parts,
          open.map((sheet) => sheet.id)
        )
      );
      rediff();
    } catch (error) {
      log.warn("Checking the new sheets failed", error);
    } finally {
      if (checkRef.current === controller) checkRef.current = undefined;
    }
  }, [blueprintRef, setReport, rediff, pendingSheets]);

  const refresh = useCallback(
    async (silent = false) => {
      const { canEdit: allowed, ornate: viewer, ready: loaded } = latestRef.current;
      if (!allowed || !viewer || !loaded) return;
      const seq = ++checkSeqRef.current;
      setChecking(true);
      try {
        const next = await runCheck();
        if (!next || seq !== checkSeqRef.current) return;
        reportEpochRef.current++;
        setReport(next);
        setLastChecked(Date.now());
        // A sheet that couldn't be read has no rows to find: its declined changes stay.
        const unread = unreadRowPrefixes(next);
        const pruned = pruneDeclinedUpdates(declinedRef.current, reportRowIds(next), (id) =>
          unread.some((prefix) => id.startsWith(prefix))
        );
        if (pruned !== declinedRef.current) setDeclined(pruned);
        if (editedDuringCheckRef.current) {
          editedDuringCheckRef.current = false;
          rediff();
        }
        // What changed on the blueprint while the check ran (a sheet added or loaded).
        void checkNewSheets();
      } catch (error) {
        log.warn("Checking for updates failed", error);
        if (!silent && seq === checkSeqRef.current) {
          latestRef.current.showToast({ title: "Couldn't check for updates", variant: "error" });
        }
      } finally {
        if (seq === checkSeqRef.current) setChecking(false);
      }
    },
    [runCheck, setReport, setDeclined, rediff, checkNewSheets]
  );

  // Leaving the blueprint cancels its check and forgets what it found.
  useEffect(() => {
    startedRef.current = false;
    const stored = readDeclinedUpdates(client.project, blueprintId);
    declinedRef.current = stored;
    setDeclinedState(stored);
    reportRef.current = undefined;
    checkedSheetIdsRef.current = new Set();
    setReportState(undefined);
    setLastChecked(undefined);
    setChecking(false);
    setSelectedRowId(undefined);
    setHoveredRowId(undefined);
    setPopover(undefined);
    setSheetViews({});
    return () => {
      checkSeqRef.current++;
      checkRef.current?.abort();
      checkRef.current = undefined;
      applyRef.current?.abort();
      clearTimeout(rediffTimerRef.current);
      unbindAppliedToastRef.current?.();
      unbindAppliedToastRef.current = undefined;
    };
  }, [blueprintId, client]);

  // The check runs on every open, once the blueprint has loaded.
  useEffect(() => {
    if (!canEdit || !ready || !ornate || !blueprintId || startedRef.current) return;
    startedRef.current = true;
    void refresh(true);
  }, [canEdit, ready, ornate, blueprintId, refresh]);

  const review = useCallback(
    (scope: UpdateScope = {}) => {
      if (!latestRef.current.canEdit) return;
      latestRef.current.onShowUpdates?.();
      setTabRequest({ sheetId: scope.sheetId, nonce: ++tabRequestNonce });
      void refresh();
    },
    [refresh, setTabRequest]
  );

  useEffect(() => {
    if (!ornate || !canEdit) return;
    return provideSheetUpdateCheck(ornate, (sheetId) => review({ sheetId }));
  }, [ornate, canEdit, review]);

  /** Works the changes out again soon, once a burst of edits or loads is over. */
  const scheduleRediff = useCallback(() => {
    clearTimeout(rediffTimerRef.current);
    rediffTimerRef.current = setTimeout(() => {
      rediff();
      void checkNewSheets();
    }, REDIFF_DEBOUNCE_MS);
  }, [rediff, checkNewSheets]);

  // After every history step (edit, undo, redo, apply) the changes are worked out again. A box
  // whose asset an apply changed also takes the rule groups of its link along through undo/redo
  // (the history notifies after every step it applies or records).
  useEffect(() => {
    if (!ornate) return;
    const { history } = ornate;
    return history.subscribe(() => {
      scheduleRediff();
      if (linkTracker.size === 0) return;
      const replacements = linkTracker.reconcile(ornate.stage, shapeRuleGroupsRef.current ?? {});
      if (replacements.size === 0) return;
      commitBlueprint((blueprint) => ({
        ...blueprint,
        shapeRuleGroups: withRuleGroups(blueprint.shapeRuleGroups, replacements),
      }));
      // The next step's "before" must hold these groups, not the ones undo/redo left behind.
      history.refreshMeta();
      dispatchRuleEvalStageHydrated([...replacements.keys()]);
    });
  }, [ornate, commitBlueprint, shapeRuleGroupsRef, linkTracker, scheduleRediff]);

  // The history says nothing about changes it doesn't step (a system save such as the sheet copy
  // maintenance, edits past its undo limit, a sheet that was added) or a sheet that finishes
  // loading: the stage does. Adding a sheet saves, and the sheet is checked once it has loaded.
  useEffect(() => {
    if (!ornate) return;
    const { stage } = ornate;
    // Sheets re-raster as the view zooms: only one that is waiting to be checked is of interest.
    const onRasterReady = () => {
      if (pendingSheets(ornate).pending.length > 0) scheduleRediff();
    };
    stage.on(`${ornate.SAVE_EVENT}.updatesRediff`, scheduleRediff);
    stage.on("fileUrlRasterReady.updatesRediff", onRasterReady);
    return () => {
      stage.off(".updatesRediff");
    };
  }, [ornate, scheduleRediff, pendingSheets]);

  const announceApplied = useCallback(
    (
      viewer: CogniteOrnate,
      {
        sheetCount,
        recorded,
        failedSheetCount,
        skippedLockedBoxes,
        skippedSheetCount,
      }: AppliedUpdates
    ) => {
      const { showToast, hideToast } = latestRef.current;
      if (skippedSheetCount > 0) {
        showToast({
          title: `Skipped ${countSheets(skippedSheetCount)}`,
          message: SHEET_CHANGED_MESSAGE,
          variant: "info",
        });
      }
      if (skippedLockedBoxes > 0) {
        showToast({ title: lockedBoxesNote(skippedLockedBoxes), variant: "info" });
      }
      if (failedSheetCount > 0) {
        showToast({
          title: `Couldn't update ${countSheets(failedSheetCount)}`,
          message: "Refresh the updates to try again.",
          variant: "error",
        });
      }
      if (sheetCount === 0) {
        if (failedSheetCount === 0 && skippedSheetCount === 0 && skippedLockedBoxes === 0)
          showToast({ title: "Everything is up to date", variant: "info" });
        return;
      }
      unbindAppliedToastRef.current?.();
      unbindAppliedToastRef.current = showHistoryStepToast({
        toast: {
          title: `Updated ${countSheets(sheetCount)}`,
          variant: "success",
          ...(recorded ? { action: { label: "Undo", onClick: () => viewer.history.undo() } } : {}),
        },
        history: recorded ? viewer.history : undefined,
        showToast,
        hideToast,
      });
    },
    []
  );

  const closePopover = useCallback(() => setPopover(undefined), []);

  const accept = useCallback(
    async (rowIds: Iterable<string>) => {
      const viewer = latestRef.current.ornate;
      const current = reportRef.current;
      if (!viewer || !current || !latestRef.current.canEdit || applyingRef.current) return;
      const ids = withFollowingRows(current.sheets, rowIds);
      const todo = acceptedChanges(current.sheets, ids);
      if (todo.length === 0) return;
      setPopover(undefined);
      setSelectedRowId((selected) =>
        selected !== undefined && ids.has(selected) ? undefined : selected
      );
      const epoch = reportEpochRef.current;
      applyingRef.current = true;
      try {
        const needsNetwork = todo.some(({ change }) => change.prepare || change.preview);
        if (needsNetwork) {
          applyRef.current?.abort();
          const controller = new AbortController();
          applyRef.current = controller;
          const progress = latestRef.current.showToast({
            title: "Updating sheets…",
            variant: "info",
            duration: 0,
          });
          try {
            for (const { change } of todo) {
              if (controller.signal.aborted) return;
              try {
                // Nothing is applied from what could not be read: a failed read throws in apply.
                await change.preview?.(controller.signal);
                await change.prepare?.();
              } catch (error) {
                log.warn("Preparing sheet update failed", error);
              }
            }
          } finally {
            latestRef.current.hideToast(progress);
          }
          if (
            controller.signal.aborted ||
            !latestRef.current.canEdit ||
            latestRef.current.ornate !== viewer
          )
            return;
        }
        const groupsBefore = shapeRuleGroupsRef.current ?? {};
        // A Refresh that finished while the changes were being prepared replaced them with ones
        // that weren't (a version would be applied without its sheet copy): those that were
        // prepared are applied. Edits only re-worked the same changes, so the latest list stands.
        const sheets =
          reportEpochRef.current === epoch
            ? (reportRef.current?.sheets ?? current.sheets)
            : current.sheets;
        const result = applyBlueprintUpdates({
          ornate: viewer,
          sheets,
          accepted: ids,
          sources: latestRef.current.sources,
          getBlueprint: () => blueprintRef.current,
          commitBlueprint,
        });
        linkTracker.record(result.linkChanges, groupsBefore, shapeRuleGroupsRef.current ?? {});
        if (result.removedKeys.length > 0) {
          const removed = new Set(result.removedKeys);
          setPinnedCards((prev) => prev.filter((card) => !removed.has(card.shapeId ?? "")));
          setPinnedTsCards((prev) => prev.filter((card) => !removed.has(card.shapeId ?? "")));
          latestRef.current.onShapesRemoved?.(removed);
        }
        // The blueprint now matches CDF for what was applied: those changes are gone from the list.
        rediff();
        announceApplied(viewer, result);
      } finally {
        applyingRef.current = false;
      }
    },
    [
      blueprintRef,
      shapeRuleGroupsRef,
      commitBlueprint,
      linkTracker,
      setPinnedCards,
      setPinnedTsCards,
      announceApplied,
      rediff,
    ]
  );

  const decline = useCallback(
    (rowIds: Iterable<string>) => {
      const current = reportRef.current;
      if (!current) return;
      const ids = withFollowingRows(current.sheets, rowIds);
      setPopover(undefined);
      setSelectedRowId((selected) =>
        selected !== undefined && ids.has(selected) ? undefined : selected
      );
      setDeclined(new Set([...declinedRef.current, ...ids]));
    },
    [setDeclined]
  );

  /** The ids of the changes in a sheet (or every sheet) nobody has answered yet and that can be accepted. */
  const newRowIds = useCallback((sheetId?: string): string[] => {
    const { sheets } = reviewUpdates(reportRef.current, declinedRef.current);
    return sheets
      .filter((sheet) => sheetId === undefined || sheet.id === sheetId)
      .flatMap((sheet) => sheet.newRows.filter((row) => !row.row.blocked).map((row) => row.id));
  }, []);

  const acceptSheet = useCallback(
    (sheetId: string) => accept(newRowIds(sheetId)),
    [accept, newRowIds]
  );
  const declineSheet = useCallback(
    (sheetId: string) => decline(newRowIds(sheetId)),
    [decline, newRowIds]
  );
  const acceptAll = useCallback(() => accept(newRowIds()), [accept, newRowIds]);
  const declineAll = useCallback(() => decline(newRowIds()), [decline, newRowIds]);

  const refreshNow = useCallback(() => refresh(), [refresh]);

  const reviewModel = useMemo(() => reviewUpdates(report, declined), [report, declined]);

  const setTabOpen = useCallback((open: boolean) => {
    setTabOpenState(open);
    if (open) return;
    setHoveredRowId(undefined);
    setSelectedRowId(undefined);
    setPopover(undefined);
    setSheetViews({});
  }, []);

  const focusSheet = useCallback((sheetId: string) => {
    const viewer = latestRef.current.ornate;
    const node = viewer?.layers.main.findOne(
      (candidate: { attrs: { type?: unknown }; id: () => string }) =>
        candidate.attrs.type === "FILE_URL" && candidate.id() === sheetId
    );
    if (viewer && node) viewer.zoomToNode(node);
  }, []);

  const focusRow = useCallback((rowId: string) => {
    setSelectedRowId(rowId);
    const viewer = latestRef.current.ornate;
    const entry = updateRowEntries(reportRef.current?.sheets ?? []).find((e) => e.id === rowId);
    const rect = entry?.row.after ?? entry?.row.before;
    if (!viewer || !rect) return;
    const area = {
      x: rect.x + rect.width / 2 - Math.max(rect.width * FOCUS_CONTEXT, FOCUS_MIN_SIZE) / 2,
      y: rect.y + rect.height / 2 - Math.max(rect.height * FOCUS_CONTEXT, FOCUS_MIN_SIZE) / 2,
      width: Math.max(rect.width * FOCUS_CONTEXT, FOCUS_MIN_SIZE),
      height: Math.max(rect.height * FOCUS_CONTEXT, FOCUS_MIN_SIZE),
    };
    const viewport = { width: viewer.stage.width(), height: viewer.stage.height() };
    const scale = fitScaleForRect(
      area,
      viewport,
      0,
      viewer.constants.SCALE_MIN,
      viewer.constants.SCALE_MAX
    );
    viewer.zoomTo(zoomStageLocationForRect(area, viewport, scale), { scale });
  }, []);

  const setSheetView = useCallback((sheetId: string, view: SheetView) => {
    setSheetViews((prev) => ({ ...prev, [sheetId]: view }));
  }, []);

  // The highlights live on the sheets only while the Updates tab is open.
  useEffect(() => {
    if (!ornate || !tabOpen || !canEdit) return;
    const overlay = createReviewOverlay(ornate, ({ rowId, clientX, clientY }) => {
      setSelectedRowId(rowId);
      setPopover({ rowId, x: clientX, y: clientY });
    });
    overlayRef.current = overlay;
    const stopMotion = onViewportChange(ornate.stage, () => setPopover(undefined));
    return () => {
      stopMotion();
      overlay.clear();
      if (overlayRef.current === overlay) overlayRef.current = undefined;
    };
  }, [ornate, tabOpen, canEdit]);

  useEffect(() => {
    const boxes: OverlayBox[] = [];
    for (const sheet of reviewModel.sheets) {
      for (const { id, row } of [...sheet.newRows, ...sheet.declinedRows]) {
        const common = { rowId: id, kind: row.kind, blocked: Boolean(row.blocked) };
        if (row.kind === "added" && row.after) {
          boxes.push({ ...common, rect: row.after, role: "target" });
        } else if (row.kind === "removed" && row.before) {
          boxes.push({ ...common, rect: row.before, role: "target" });
        } else if (row.kind === "assetChanged" && row.before) {
          boxes.push({
            ...common,
            rect: row.before,
            role: "target",
            ...(row.tagChange ? { label: `${row.tagChange.from} -> ${row.tagChange.to}` } : {}),
          });
        } else if (row.kind === "moved") {
          if (row.before) boxes.push({ ...common, rect: row.before, role: "current" });
          if (row.after) boxes.push({ ...common, rect: row.after, role: "target" });
        }
      }
    }
    overlayRef.current?.setBoxes(boxes);
    // The overlay is made by the effect above; this one runs again when the tab opens.
  }, [reviewModel, tabOpen, ornate]);

  useEffect(() => {
    overlayRef.current?.setHighlight(hoveredRowId ?? selectedRowId);
  }, [hoveredRowId, selectedRowId, tabOpen, ornate, reviewModel]);

  // Once a sheet has no new document version to show (it was applied, or it is gone), its
  // Before / After choice is over: a later version starts at Before.
  useEffect(() => {
    setSheetViews((prev) => {
      const kept = Object.entries(prev).filter(([sheetId]) =>
        reviewModel.sheets.some((sheet) => sheet.id === sheetId && sheet.hasAfterView)
      );
      return kept.length === Object.keys(prev).length ? prev : Object.fromEntries(kept);
    });
  }, [reviewModel]);

  // The "after" pages, which follow their sheet when it moves or is resized.
  useEffect(() => {
    const viewer = ornate;
    if (!viewer || !tabOpen) return;
    const watched: Konva.Node[] = [];
    const buildPages = (): AfterPage[] => {
      const pages: AfterPage[] = [];
      for (const sheet of report?.sheets ?? []) {
        if (sheetViews[sheet.id] !== "after") continue;
        const afterDocument = sheet.changes.find((change) => change.afterDocument)?.afterDocument;
        const node = viewer.layers.main.findOne(
          (candidate: { attrs: { type?: unknown }; id: () => string }) =>
            candidate.attrs.type === "FILE_URL" && candidate.id() === sheet.id
        );
        if (!afterDocument || !node) continue;
        if (!watched.includes(node)) watched.push(node);
        const config: AfterPage["config"] = { ...afterDocument };
        for (const attr of AFTER_ATTRS) {
          const value: unknown = node.getAttr(attr);
          if (value !== undefined) Object.assign(config, { [attr]: value });
        }
        pages.push({ sheetId: sheet.id, config });
      }
      return pages;
    };
    const follow = () => overlayRef.current?.setAfterPages(buildPages());
    follow();
    const events = AFTER_PLACEMENT_ATTRS.map((attr) => `${attr}Change.updatesAfter`).join(" ");
    for (const node of watched) node.on(events, follow);
    return () => {
      for (const node of watched) node.off(".updatesAfter");
    };
  }, [ornate, tabOpen, report, sheetViews]);

  return {
    sheets: reviewModel.sheets,
    newCount: reviewModel.newCount,
    checked: report !== undefined,
    checking,
    lastChecked,
    selectedRowId,
    popover,
    sheetViews,
    accept,
    decline,
    acceptSheet,
    declineSheet,
    acceptAll,
    declineAll,
    refresh: refreshNow,
    review,
    setTabOpen,
    hoverRow: setHoveredRowId,
    selectRow: setSelectedRowId,
    focusRow,
    focusSheet,
    setSheetView,
    closePopover,
  };
}
