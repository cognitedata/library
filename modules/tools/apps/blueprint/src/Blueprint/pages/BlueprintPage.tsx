import Blueprint, { type BlueprintHandle } from "@/Blueprint/Blueprint";
import { Sidebar } from "@/Blueprint/Sidebar";
import StatusMessage from "@/Blueprint/StatusMessage";
import TopBarComponent from "@/Blueprint/TopBar";
import { BlueprintActions } from "@/Blueprint/TopBar/BlueprintActions";
import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import {
  agentSummaryKey,
  useBlueprintAgentServer,
} from "@/Blueprint/agent/host/useBlueprintAgentServer";
import { PopulateDocumentsModal } from "@/Blueprint/components/PopulateDocumentsModal";
import { PopulateTimeSeriesModal } from "@/Blueprint/components/PopulateTimeSeriesModal/PopulateTimeSeriesModal";
import { RecentlyDeletedSaveNotice } from "@/Blueprint/components/RecentlyDeletedBlueprint/RecentlyDeletedSaveNotice";
import { ReportsModal } from "@/Blueprint/components/ReportsModal";
import {
  ShapeCommentPanel,
  accessRightsToMentionOptions,
} from "@/Blueprint/components/ShapeCommentPanel";
import { DEFAULT_BLUEPRINT_SIDEBAR_WIDTH } from "@/Blueprint/consts";
import { addDocumentsToBlueprint } from "@/Blueprint/hooks/add-documents";
import { NO_EDIT_ACCESS_REASON } from "@/Blueprint/hooks/getEditAccess";
import { UNLINKED_POPULATE_SHAPE_ID } from "@/Blueprint/hooks/usePopulateTimeSeries";
import {
  latestBlueprintNetworkFlatShapeCount,
  latestBlueprintNetworkTsCount,
} from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import { useRuleScopeMaintenance } from "@/Blueprint/hooks/useRuleScopeMaintenance";
import { frameShapesInView } from "@/Blueprint/pages/frameShapesInView";
import type { AddFileResult } from "@/Blueprint/pages/useBlueprint";
import { SaveBlueprintReportDialog } from "@/Blueprint/reports/SaveBlueprintReportDialog";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import type {
  BlueprintComment,
  BlueprintDefinition,
  BlueprintReference,
} from "@/Blueprint/typings";
import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import {
  type BlueprintActionId,
  getBlueprintActionAvailability,
} from "@/Blueprint/utils/blueprint-actions";
import {
  applyDefaultEnableToBlueprint,
  mergeLiveRuleToggleSource,
  pendingRuleGraphMatchesBlueprint,
} from "@/Blueprint/utils/blueprint-load-utils";
import { collectCanvasFileExternalIds } from "@/Blueprint/utils/canvas-file-ids";
import {
  collectCanvasTsChipExternalIds,
  collectCanvasTsExternalIds,
  collectCanvasTsTags,
} from "@/Blueprint/utils/canvas-timeseries-ids";
import { canCommentWithAccess } from "@/Blueprint/utils/comment-access";
import { checkExportComplete } from "@/Blueprint/utils/export-guard";
import { buildDraftScope, resolveRestore } from "@/Blueprint/utils/pending-save/draft-adopt";
import { draftsHoldUserEdit } from "@/Blueprint/utils/pending-save/draft-store";
import { isMissingBlueprint } from "@/Blueprint/utils/pending-save/missing-blueprint";
import { resolveVisibility, visibilityAccessFields } from "@/Blueprint/utils/resolve-visibility";
import {
  readRuleToggles,
  rememberRuleToggles,
  ruleToggleScope,
} from "@/Blueprint/utils/rule-toggle-storage";
import { isToggleOnlyChange } from "@/Blueprint/utils/rule-toggle-utils";
import {
  SAVE_FAILURES_BEFORE_NOTICE,
  SAVE_REFUSALS_BEFORE_FAILURE,
  SAVE_REFUSED_MESSAGE,
  type SaveErrorKind,
  type UnsavedShape,
  classifySaveError,
  describeSaveError,
  partitionSaveableShapes,
  sanitizeShapesForSave,
  saveRetryDelayMs,
  shapesSignature,
} from "@/Blueprint/utils/save-robustness";
import { getShapeCommentResourceLabel } from "@/Blueprint/utils/shapeCommentResourceLabel";
import { getShareCapabilities } from "@/Blueprint/utils/share-capabilities";
import { timeSeriesTag } from "@/Blueprint/utils/timeSeriesSource";
import { showHistoryStepToast } from "@/Blueprint/utils/toast-history";
import { useToast } from "@/components/Toast";
import { OpenAtlasButton } from "@/components/layout/OpenAtlasButton";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useNavigation } from "@/contexts/NavigationContext";
import { useProfilesMap } from "@/contexts/ProfilesContext";
import type { CogniteOrnate, OrnateExport, OrnateShapeType } from "@/ornate";
import {
  type Rect,
  flattenOrnateExport,
  getAnnotationsFromCDF,
  getFileFromCDF,
  setFileErrorHandler,
} from "@/ornate";
import {
  fileUrlShapesFullyHydratedOnCanvas,
  fileUrlShapesLoadingOnCanvas,
} from "@/ornate/file-url-hydration";
import type { OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import { initialCapForBackgroundFileCount } from "@/ornate/shapes/file-url/raster-config";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import { useDismissOnEscape, useIsBlockingSurfaceOpen } from "@/utils/blocking-surfaces";
import { watchLongTasks } from "@/utils/perf";
import { Button, Modal, Tooltip } from "@cognite/cogs.js";
import type { Asset, FileInfo } from "@cognite/sdk";
import { IconChartBar, IconLayoutSidebar, IconMessageCircle } from "@tabler/icons-react";
import { useQueryClient } from "@tanstack/react-query";
import Konva from "konva";
import type React from "react";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { useRecoilCallback, useRecoilState, useRecoilValue, useSetRecoilState } from "recoil";
import { v4 as uuid } from "uuid";

import { ruleEvaluationFetchingAtom } from "@/Blueprint/Blueprint/state";
import {
  removedRuleGroupIdSet,
  removedRuleGroupIdsAtom,
  settleRemovedRuleGroups,
  withoutRemovedRuleGroups,
} from "@/Blueprint/RuleGroupDrawer/removed-rule-groups";
import {
  drawerSaveStartSeq,
  pageChangeSeqSource,
} from "@/Blueprint/RuleGroupDrawer/structural-save";
import { BlueprintShareModal } from "@/Blueprint/components/BlueprintShareModal/BlueprintShareModal";
import { DeleteBlueprintModal } from "@/Blueprint/components/DeleteBlueprintModal/DeleteBlueprintModal";
import { DuplicateBlueprintModal } from "@/Blueprint/components/DuplicateBlueprintModal/DuplicateBlueprintModal";
import { RelationCard } from "@/Blueprint/components/RelationCard";
import { RestoreConflictsModal } from "@/Blueprint/components/RestoreConflictsModal/RestoreConflictsModal";
import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useEditAccess, useEditAccessDebugLog } from "@/Blueprint/hooks/useCanEditBlueprint";
import { useDeleteCanvasShapes } from "@/Blueprint/hooks/useDeleteCanvasShapes";
import { applySaveBlueprintCacheUpdates } from "@/Blueprint/hooks/useMutation/saveBlueprintCacheUpdates";
import useDeleteBlueprintMutation from "@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation";
import { useDuplicateBlueprintMutation } from "@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation";
import useSaveBlueprintMutation from "@/Blueprint/hooks/useMutation/useSaveBlueprintMutation";
import useUpdateAccessMutation from "@/Blueprint/hooks/useMutation/useUpdateAccessMutation";
import { type DraftCapture, usePendingSaveDraft } from "@/Blueprint/hooks/usePendingSaveDraft";
import { useBlueprintCommentsQuery } from "@/Blueprint/hooks/useQuery/useBlueprintCommentsQuery";
import useFetchBlueprintDefinition, {
  type FetchedBlueprintDefinition,
} from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import { useRelationCardQuery } from "@/Blueprint/hooks/useQuery/useRelationCardQuery";
import { BlueprintAgentChatProvider } from "@/Blueprint/providers/BlueprintAgentChatContext";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import {
  RelationCardProvider,
  useRelationCardContext,
} from "@/Blueprint/providers/RelationCardContext";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { diagramAnnotationTriplet } from "@/Blueprint/service/app-settings.service";
import {
  isBlueprintArchivedSaveError,
  isBlueprintSaveSkippedError,
} from "@/Blueprint/service/cdf-error-utils";
import {
  activeBlueprintAtom,
  clearPendingRuleGraphRefsOnBlueprintSwitch,
  drawerStructuralSavePendingRef,
  explicitSaveInProgressAtom,
  onDrawerStructuralSaveSuccessRef,
  pendingRuleGraphSnapshotRef,
  pendingToggleOnlyRef,
  ruleLibraryImportLockAtom,
  structuralSaveEnableMergeRef,
  withPendingRuleGraphForSave,
} from "@/Blueprint/state";
import { useBlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import {
  addAnnotationShapesTracked,
  allocateDiagramLinkedShapeId,
  annotationPassesFilters,
  configureDefaultDiagramAnnotationMarker,
  createDiagramAnnotationRect,
  diagramAnnotationPreviewBoundsOnMainLayer,
  findKonvaNodeById,
  getSuppressedDiagramAnnotationIdsForFile,
  inheritedAnnotationRuleGroups,
  isDiagramAnnotationSuppressed,
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  migrateLegacyAnnotationDefaultStyles,
  restyleLegacyDiagramAnnotationMarkersOnStage,
  setDiagramAnnotationSelection,
  stampAnnotationLinkAttrs,
  stampSuppressedDiagramAnnotationsFromOrnateShapes,
  suppressedIdsForSplitPages,
} from "@/Blueprint/utils/annotation-canvas";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import {
  computeIsCanvasContentReady,
  shouldWaitForInFlightPdfLoads,
} from "@/Blueprint/utils/canvas-overlay-gate";
import {
  collectRuleGroupIdsForExplodeMigration,
  getBulkRuleGroupIds,
  getBundleBulkApplyRuleGroupIds,
} from "@/Blueprint/utils/getBulkRuleGroupIds";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import {
  BLUEPRINT_LEVEL_COMMENT_MAP_KEY,
  PENDING_COMMENT_SHAPE_SESSION_KEY,
  markBlueprintCommentsSeen,
} from "@/utils/commentReadState";
import { createLogger } from "@/utils/logger";

import { BlueprintLoadingOverlay } from "./BlueprintLoadingOverlay";
import { FullScreenOverlay, PageWrapper } from "./elements";
import useBlueprint, { MAX_BACKGROUND_FILES, PAGE_LIMIT_EXCEEDED_ERROR } from "./useBlueprint";

/** Which comment drawer is open: none, hub (all threads + general compose), or one shape thread. */
type CommentPanelTarget = { kind: "closed" } | { kind: "hub" } | { kind: "shape"; shapeId: string };

import {
  collectCanvasAssetShapes,
  isFileURLAttrsForAnnotations,
  ornateAttrsToAnnotationFileURLConfig,
  runPooled,
  warnIfShapesMissingTypeAfterLoad,
} from "@/Blueprint/pages/blueprintPage.utils";

const SUPPORTED_SHAPE_TYPES: OrnateShapeType[] = ["RECT", "CIRCLE", "LINE", "TEXT"];

const CLICK_ZOOM_SCALE = 0.75;
const CLICK_ZOOM_PADDING = 48;

const log = createLogger("BlueprintPage");

/** Max parallel annotation prefetches during blueprint load (global fetch lock serializes anyway). */
const ANNOTATION_PREFETCH_CONCURRENCY = 1;
/** Force-release the load overlay if PDF renders wedge (e.g. worker saturation with 10+ files). */
const PDF_RENDER_SETTLE_TIMEOUT_MS = 120_000;

const BlueprintPage: React.FC = () => {
  const { navigate, setNavigationGuard, activeBlueprintId } = useNavigation();
  const queryClient = useQueryClient();
  const { client, blueprintService, user } = useServiceContext();
  const { config: appDmConfig } = useAppConfig();
  const { canEdit: canEditAppRole, canAdminister } = useAppRole();
  const blueprintAgentId = useBlueprintAgentId();
  const diagramViews = useMemo(() => diagramAnnotationTriplet(appDmConfig), [appDmConfig]);
  const { ornateViewer, setOrnateViewer } = useBlueprintContext();
  const noViewerRef = useRef<CogniteOrnate | undefined>(undefined);
  const deleteCanvasShapes = useDeleteCanvasShapes(ornateViewer ?? noViewerRef);
  const [blueprint, setBlueprint] = useRecoilState(activeBlueprintAtom);
  /** Read by the canvas-history adapter (created once per viewer) to see the latest rule groups. */
  const shapeRuleGroupsRef = useRef(blueprint?.shapeRuleGroups);
  shapeRuleGroupsRef.current = blueprint?.shapeRuleGroups;
  const ruleLibraryImportLock = useRecoilValue(ruleLibraryImportLockAtom);
  const explicitSaveInProgress = useRecoilValue(explicitSaveInProgressAtom);
  const setExplicitSaveInProgress = useSetRecoilState(explicitSaveInProgressAtom);
  /** Latest blueprint for saves — `onSave()` must not read a stale `blueprint` closure (e.g. setTimeout after addRuleGroupsFromImport). */
  const blueprintForSaveRef = useRef<BlueprintDefinition | undefined>(undefined);
  blueprintForSaveRef.current = blueprint ?? undefined;
  const [isBlueprintSidebarOpen, setIsBlueprintSidebarOpen] = useState(true);
  const [blueprintSidebarWidth, setBlueprintSidebarWidth] = useState(
    DEFAULT_BLUEPRINT_SIDEBAR_WIDTH
  );
  const [isReportsModalOpen, setIsReportsModalOpen] = useState(false);
  const [atlasSaveReport, setAtlasSaveReport] = useState<{
    title: string;
    markdown: string;
  } | null>(null);
  const [commentPanelTarget, setCommentPanelTarget] = useState<CommentPanelTarget>({
    kind: "closed",
  });
  const [commentPanelWidth, setCommentPanelWidth] = useState(500);
  const [sharingBlueprint, setSharingBlueprint] = useState<BlueprintReference | null>(null);
  const [duplicatingBlueprint, setDuplicatingBlueprint] = useState<BlueprintReference | null>(null);
  const [deleteConfirmOpen, setDeleteConfirmOpen] = useState(false);
  const {
    canManageVisibility: canManageShareVisibility,
    canRemovePeople: canRemoveSharePeople,
    canAddPeople: canAddSharePeople,
  } = useMemo(
    () => getShareCapabilities(sharingBlueprint, blueprintService, canAdminister),
    [sharingBlueprint, blueprintService, canAdminister]
  );
  const [isPopulateTimeSeriesOpen, setIsPopulateTimeSeriesOpen] = useState(false);
  const [isPopulateDocumentsOpen, setIsPopulateDocumentsOpen] = useState(false);
  const [backgroundFileLimitModalOpen, setBackgroundFileLimitModalOpen] = useState(false);
  const blueprintHandleRef = useRef<BlueprintHandle | null>(null);
  /**
   * True when an edit left a fully loaded canvas empty (e.g. Cmd+A, Delete). Until something is
   * drawn again, an empty canvas is the truth, not "still loading": never refill it from a snapshot.
   */
  const canvasEmptiedByEditRef = useRef(false);
  /** Re-derives linked shapes' rule groups from their scope (set by `useRuleScopeMaintenance`). */
  const ruleScopeRefreshRef = useRef<() => void>(() => {});
  /** Shapes on the canvas, or `fallback` while the canvas is empty only because it is still loading. */
  const liveShapesOr = useCallback(
    (fallback: BlueprintDefinition["ornateShapes"] | undefined) => {
      const liveExport = ornateViewer?.current?.export();
      return liveExport && (liveExport.length > 0 || canvasEmptiedByEditRef.current)
        ? liveExport
        : fallback;
    },
    [ornateViewer]
  );

  // TS externalIds already on canvas — used to disable already-added rows in the populate modal.
  // Use live ornate export so stamped attrs (coreTimeseriesExternalId) are present.
  // blueprint.ornateShapes (atom snapshot) only has these after persist().
  // Include isPopulateTimeSeriesOpen to force recomputation when modal opens (ornateViewer is a ref).
  const canvasTsExternalIds = useMemo(
    () => collectCanvasTsChipExternalIds(liveShapesOr(blueprint?.ornateShapes)),
    [liveShapesOr, blueprint?.ornateShapes, isPopulateTimeSeriesOpen]
  );

  const canvasTsTags = useMemo(
    () => collectCanvasTsTags(liveShapesOr(blueprint?.ornateShapes)),
    [liveShapesOr, blueprint?.ornateShapes, isPopulateTimeSeriesOpen]
  );

  const canvasFileExternalIds = useMemo(
    () => collectCanvasFileExternalIds(liveShapesOr(blueprint?.ornateShapes)),
    [liveShapesOr, blueprint?.ornateShapes, isPopulateDocumentsOpen]
  );

  const blueprintRuleTags = useMemo(() => {
    const tags = new Set<string>();
    for (const group of blueprint?.ruleGroups ?? []) {
      for (const tag of group.tags ?? []) {
        const trimmed = String(tag).trim();
        if (trimmed) tags.add(trimmed);
      }
    }
    return [...tags];
  }, [blueprint?.ruleGroups]);

  // Memoized asset shapes for the populate-timeseries modal — deduped by assetExternalId
  // so we get one entry per asset regardless of how many annotation shapes reference it.
  // Use live ornate export so stamped attrs (coreAssetExternalId, coreAssetSpace) are present.
  // blueprint.ornateShapes (atom snapshot) only has these after persist().
  // Include isPopulateTimeSeriesOpen to force recomputation when modal opens (ornateViewer is a ref).
  const canvasAssetShapes = useMemo(
    () => collectCanvasAssetShapes(liveShapesOr(blueprint?.ornateShapes)),
    [liveShapesOr, blueprint?.ornateShapes, isPopulateTimeSeriesOpen, isPopulateDocumentsOpen]
  );
  /** Bumps when Ornate onReady fires so load effect re-runs (ref .current changes do not re-render). */
  const [ornateReadyGeneration, setOrnateReadyGeneration] = useState(0);
  /** Avoid redundant canvas reload when React Query returns the same `ornateShapes` payload (preserves annotation rects). */
  const lastLoadedOrnateShapesSignatureRef = useRef<string | null>(null);
  /** Guard: prevents concurrent doLoad executions when the effect fires multiple times before
   *  the first doLoad sets lastLoadedOrnateShapesSignatureRef (e.g. 3 rapid re-renders). */
  const doLoadInProgressRef = useRef(false);
  const [isDoLoadInProgress, setIsDoLoadInProgress] = useState(false);
  /** While file annotation callbacks run, defer canvas sync so a concurrent effect cannot reset mid-load. */
  const annotationLoadsPendingRef = useRef(0);
  /** Bumps when all in-flight annotation loads finish so the load effect can re-evaluate deferred sync. */
  const [annotationLoadGeneration, setAnnotationLoadGeneration] = useState(0);
  /** True while any annotation-load callback is in-flight; keeps the loading overlay up until all PDF pages fire. */
  const [annotationsPending, setAnnotationsPending] = useState(false);
  /** Counts in-flight FILE_URL PDF/image renders (image.onload); separate from annotation callbacks. */
  const pdfRendersPendingRef = useRef(0);
  /** When server snapshot already has `.drawing` rects — skip annotation fetch/export on hydrate. */
  const skipServerDrawingHydrateRef = useRef(false);
  const [pdfRendersPending, setPdfRendersPending] = useState(false);
  /** Prevents repeated FILE_URL destroy/reimport when doLoad signature matches but effect re-runs. */
  const fileUrlSkipHydrationAttemptedRef = useRef(false);
  /** Bumps when all FILE_URL renders for the current load have settled (onLoad or onError). */
  const [pdfRenderGeneration, setPdfRenderGeneration] = useState(0);
  /** True after `loadIfNeeded` / empty-canvas branch completes for the current server shapes signature (not only Ornate onReady). */
  const [canvasHydrationComplete, setCanvasHydrationComplete] = useState(false);
  /** When React Query cache is poisoned with fewer TS shapes than the last network load, refetch once. */
  const poisonedTsCacheRefetchAttemptedRef = useRef(false);
  /** When React Query cache has fewer canvas shapes than the last network load, refetch once. */
  const poisonedFlatCacheRefetchAttemptedRef = useRef(false);
  const prevBlueprintExternalIdRef = useRef<string | undefined>(undefined);
  /** Only replace Recoil blueprint from server when React Query actually fetched a new snapshot — not on annotationLoadGeneration / ornateReady bumps (those would wipe unsaved shapeRuleGroups after explode). */
  const lastAppliedServerDefinitionDataUpdatedAtRef = useRef<number>(0);
  const { showToast, hideToast } = useToast();
  /** Unbinds the previous "Added N ..." toast from its undo step before the next one is shown. */
  const unbindAddedToastRef = useRef<() => void>();
  useEffect(() => () => unbindAddedToastRef.current?.(), []);
  const showAddedToast = useCallback(
    (title: string, recorded: boolean) => {
      unbindAddedToastRef.current?.();
      unbindAddedToastRef.current = showHistoryStepToast({
        toast: { title, variant: "success" },
        history: recorded ? ornateViewer?.current?.history : undefined,
        showToast,
        hideToast,
      });
    },
    [ornateViewer, showToast, hideToast]
  );
  const duplicateBlueprintMutation = useDuplicateBlueprintMutation();
  const deleteBlueprintMutation = useDeleteBlueprintMutation();

  // Auto-save state
  const [lastSavedAt, setLastSavedAt] = useState<Date | null>(null);
  const isDirtyRef = useRef(false);
  /** Mirrors `isDirtyRef` for rendering (top-bar status, autosave debounce). */
  const [isDirty, setIsDirty] = useState(false);
  /** Bumped on every change, so a save can tell whether edits arrived while it ran. */
  const changeSeqRef = useRef(0);
  /** Mirrors the page's write access (assigned each render): whoever cannot save has nothing to protect. */
  const canWriteBlueprintRef = useRef(false);
  const markDirty = useCallback((dirty: boolean) => {
    // A viewer's edits (a toggle that assigns a group) are never saved, so they never count as
    // unsaved: dirty would keep every newer server snapshot from being applied.
    if (dirty && !canWriteBlueprintRef.current) return;
    if (dirty) changeSeqRef.current += 1;
    isDirtyRef.current = dirty;
    setIsDirty(dirty);
  }, []);
  /** Why the last save attempt could not run yet (loading, evaluating, …); cleared on success. */
  const [saveBlockReason, setSaveBlockReason] = useState<string | undefined>();
  const saveBlockReasonRef = useRef<string | undefined>(undefined);
  /** Bumped on every blocked attempt, so autosave checks again a little later. */
  const [saveBlockTick, setSaveBlockTick] = useState(0);
  /** The last failed save; retried automatically unless it was a permission error. */
  const [saveFailure, setSaveFailure] = useState<{
    kind: SaveErrorKind;
    message: string;
    attempts: number;
    retryAt?: number;
  } | null>(null);
  const saveFailureRef = useRef(saveFailure);
  saveFailureRef.current = saveFailure;
  /** Refusals by the service's incomplete-export guard in a row with nothing left loading. */
  const saveRefusalsRef = useRef(0);
  const saveRetryTimerRef = useRef<number | undefined>(undefined);
  const activeAnnotationChunkCancelsRef = useRef<Set<() => void>>(new Set());
  /** Shapes on the canvas that were left out of the last save (see `partitionSaveableShapes`). */
  const [unsavedShapes, setUnsavedShapes] = useState<UnsavedShape[]>([]);
  const unsavedShapesRef = useRef(unsavedShapes);
  unsavedShapesRef.current = unsavedShapes;
  /** Shapes DMS rejected, by id, with the serialized shape that was rejected. */
  const rejectedShapesRef = useRef(new Map<string, { json: string; message: string }>());
  /** True once the current blueprint has fully loaded; from then on, the canvas is the truth. */
  const canvasLoadSettledRef = useRef(false);
  /** Top-level shape ids the latest save left out (unreadable or rejected data). */
  const leftOutOfSaveIdsRef = useRef<ReadonlySet<string>>(new Set());
  const lastSavedBlueprintRef = useRef<BlueprintDefinition | undefined>(undefined);
  type OnSaveOptions = {
    skipEvalWait?: boolean;
  };
  /** Stable ref to the latest onSave — lets blueprintOnAnnotationsLoad trigger a save without being in its deps. */
  const onSaveRef = useRef<
    (nextBlueprint?: BlueprintDefinition, options?: OnSaveOptions) => Promise<boolean>
  >(() => Promise.resolve(false));
  /** Set once this blueprint is being deleted: nothing may write to it from then on. */
  const blueprintDeletedRef = useRef(false);
  /**
   * Set when a save was refused because the blueprint is in Recently deleted (or gone for good).
   * Saving stops until the blueprint is restored; the edits stay in the local draft.
   */
  const [archivedSave, setArchivedSave] = useState<{
    message: string;
    removedForGood: boolean;
  } | null>(null);
  const archivedSaveRef = useRef(archivedSave);
  archivedSaveRef.current = archivedSave;
  const startRenameRef = useRef<(() => void) | null>(null);

  // Register file error handler for toast notifications
  useEffect(() => {
    setFileErrorHandler((toast) => {
      showToast({
        title: toast.title,
        message: toast.message,
        variant: toast.variant,
        fileName: toast.fileName,
        duration: toast.duration,
      });
    });
  }, [showToast]);
  // Blueprint id comes from the URL (NavigationContext); mint one when creating a new blueprint.
  const mintedBlueprintIdRef = useRef<string | null>(null);

  useEffect(() => {
    if (activeBlueprintId != null) return;
    if (mintedBlueprintIdRef.current != null) return;
    const newId = uuid();
    mintedBlueprintIdRef.current = newId;
    log.debug("Minting new blueprint id for URL", { newId });
    navigate("blueprint", { blueprintId: newId, replace: true });
  }, [activeBlueprintId, navigate]);

  const externalId = activeBlueprintId ?? mintedBlueprintIdRef.current ?? "";
  /**
   * Rule groups the user deleted that DMS has not caught up with: a snapshot, a save in flight or
   * the union merge of the pending rule graph can still carry them, and must not bring them back.
   */
  const dropRemovedRuleGroups = useRecoilCallback(
    ({ snapshot }) =>
      <T extends BlueprintDefinition | undefined | null>(definition: T, key?: string): T =>
        withoutRemovedRuleGroups(
          definition,
          removedRuleGroupIdSet(
            snapshot.getLoadable(removedRuleGroupIdsAtom(key ?? externalId)).getValue()
          )
        ),
    [externalId]
  );
  /** A new server snapshot lists these groups: a saved removal it no longer lists is done for good. */
  const settleRemovedGroups = useRecoilCallback(
    ({ set }) =>
      (key: string, serverGroupIds: ReadonlySet<string>) =>
        set(removedRuleGroupIdsAtom(key), (entries) =>
          settleRemovedRuleGroups(entries, serverGroupIds)
        ),
    []
  );

  const isCanvasContentReadyRef = useRef(false);

  const {
    addFile,
    annotationLabels,
    setAnnotationLabels,
    handleAnnotationClick,
    addRuleGroupsFromImport,
  } = useBlueprint(ornateViewer, {
    isCanvasContentReady: () => isCanvasContentReadyRef.current,
  });

  const blueprintOnAnnotationsLoad = useCallback(
    (nextAnnotations: OrnateFileAnnotation[], annotationShapes: Konva.Rect[], fileId?: string) => {
      annotationLoadsPendingRef.current += 1;
      setAnnotationsPending(true);
      const finishLoad = () => {
        annotationLoadsPendingRef.current -= 1;
        if (annotationLoadsPendingRef.current === 0) {
          setAnnotationsPending(false);
          setAnnotationLoadGeneration((n) => n + 1);
        }
      };
      let handedOff = false;
      try {
        setAnnotationLabels((current) => [...(current || []), ...nextAnnotations]);

        const shapesToAdd: Rect[] = [];
        const previews: Konva.Node[] = [];
        const adoptedExisting: Konva.Node[] = [];
        const suppressedForFile = fileId
          ? getSuppressedDiagramAnnotationIdsForFile(
              blueprintForSaveRef.current,
              fileId,
              ornateViewer?.current?.stage
            )
          : new Set<string>();
        log.debug(
          `[blueprintOnAnnotationsLoad] Processing ${nextAnnotations.length} annotations, ${annotationShapes.length} shapes`
        );
        nextAnnotations.forEach((annotation, i) => {
          if (isDiagramAnnotationSuppressed(suppressedForFile, String(annotation.id), fileId)) {
            log.debug(`[Skip] Annotation ${annotation.id} suppressed after user delete`);
            return;
          }
          if (!annotationPassesFilters(annotation)) {
            log.debug(`[Skip] Annotation ${annotation.id} failed filter:`, {
              status: annotation.metadata?.status,
              resourceType: annotation.resourceType,
              assetExternalId: annotation.metadata?.assetExternalId,
            });
            return;
          }

          const annotationPage = Number(annotation.metadata?.page) || 1;
          const { shapeId, skip } = allocateDiagramLinkedShapeId(
            ornateViewer?.current?.stage,
            String(annotation.id),
            fileId,
            annotationPage
          );
          if (skip) {
            const stage = ornateViewer?.current?.stage;
            const existing = stage ? findKonvaNodeById(stage, shapeId) : undefined;
            if (existing) {
              stampAnnotationLinkAttrs(existing, annotation);
              configureDefaultDiagramAnnotationMarker(existing, stage, annotation);
              adoptedExisting.push(existing);
            }
            log.debug(`[Skip] Annotation ${annotation.id} already has shape ${shapeId}`);
            return;
          }

          const konvaShape = annotationShapes[i];
          if (!konvaShape) {
            log.warn(
              `[Skip] Annotation ${annotation.id} at index ${i} has no matching konvaShape`,
              {
                annotationId: annotation.id,
                assetExternalId: annotation.metadata?.assetExternalId,
                totalAnnotations: nextAnnotations.length,
                totalShapes: annotationShapes.length,
              }
            );
            return;
          }

          log.debug(`[Adding] Annotation ${annotation.id} → shape ${shapeId}`);

          const newShape = createDiagramAnnotationRect({
            annotation,
            shapeId,
            fileId,
            pageNumber: annotationPage,
            bounds: diagramAnnotationPreviewBoundsOnMainLayer(
              konvaShape,
              ornateViewer?.current?.layers.main
            ),
            stage: ornateViewer?.current?.stage,
          });
          shapesToAdd.push(newShape);
          previews.push(konvaShape);
        });

        if (adoptedExisting.length > 0) {
          ornateViewer?.current?.history?.adoptSystemNodes(adoptedExisting);
        }

        if (shapesToAdd.length > 0) {
          if (fileId) {
            setBlueprint((prev) => {
              if (!prev) return prev;
              const inherited = inheritedAnnotationRuleGroups(
                prev,
                fileId,
                shapesToAdd.map((s) => s.shape)
              );
              if (!Object.keys(inherited).length) return prev;
              return {
                ...prev,
                shapeRuleGroups: {
                  ...prev.shapeRuleGroups,
                  ...inherited,
                },
              };
            });
          }
          const viewer = ornateViewer?.current;
          if (viewer) {
            handedOff = true;
            addAnnotationShapesTracked(
              viewer,
              shapesToAdd,
              previews,
              fileId,
              activeAnnotationChunkCancelsRef.current,
              finishLoad
            );
          }
        }
        log.debug(`[blueprintOnAnnotationsLoad] Created ${shapesToAdd.length} shapes`);
      } catch (err) {
        log.error("Error in onAnnotationsLoad", err);
      } finally {
        if (!handedOff) {
          finishLoad();
        }
      }
    },
    [ornateViewer, setAnnotationLabels, setBlueprint, setAnnotationsPending]
  );

  const onFileUrlRenderSettled = useCallback(() => {
    pdfRendersPendingRef.current = Math.max(0, pdfRendersPendingRef.current - 1);
    if (pdfRendersPendingRef.current === 0) {
      const viewer = ornateViewer?.current;
      const def = blueprintForSaveRef.current;
      const fileUrlShapesOnSettle = (def?.ornateShapes ?? []).filter(
        (s: { attrs: Record<string, unknown> }) => (s.attrs?.type as string) === "FILE_URL"
      );
      if (
        viewer &&
        fileUrlShapesOnSettle.length > 0 &&
        fileUrlShapesFullyHydratedOnCanvas(viewer.layers.main, fileUrlShapesOnSettle)
      ) {
        if (skipServerDrawingHydrateRef.current) {
          lastLoadedOrnateShapesSignatureRef.current = shapesSignature(def?.ornateShapes ?? []);
        } else {
          const liveExportOnSettle = viewer.export();
          lastLoadedOrnateShapesSignatureRef.current = shapesSignature(
            liveExportOnSettle?.length ? liveExportOnSettle : (def?.ornateShapes ?? [])
          );
        }
        fileUrlSkipHydrationAttemptedRef.current = false;
      }
      window.setTimeout(() => {
        ornateViewer?.current?.moveTimeseriesLinkedDrawingShapesToTop();
      }, 0);
      setPdfRendersPending(false);
      setPdfRenderGeneration((n) => n + 1);
    }
  }, [ornateViewer]);

  useEffect(() => {
    if (!pdfRendersPending) return;
    const timeoutId = window.setTimeout(() => {
      if (pdfRendersPendingRef.current > 0) {
        log.warn("PDF render settle timeout — releasing load overlay", {
          pending: pdfRendersPendingRef.current,
        });
        pdfRendersPendingRef.current = 0;
        setPdfRendersPending(false);
        setPdfRenderGeneration((n) => n + 1);
      }
    }, PDF_RENDER_SETTLE_TIMEOUT_MS);
    return () => window.clearTimeout(timeoutId);
  }, [pdfRendersPending]);

  // Keep merge on the live CogniteOrnate instance whenever deps change. Do **not** clear merge
  // in cleanup — that briefly left explode/page-flip FileURLs without handlers (race with
  // DocumentControl). Overwrite on each update; clear only on BlueprintPage unmount (below).
  useEffect(() => {
    const v = ornateViewer?.current;
    if (!v || !client) return;
    v.registerFileUrlExplodeMerge({
      getURLFunc: getFileFromCDF(client),
      getAnnotationsFunc: getAnnotationsFromCDF(client, diagramViews),
      onAnnotationsLoad: blueprintOnAnnotationsLoad,
      onAnnotationClick: handleAnnotationClick,
    });
  }, [
    ornateReadyGeneration,
    client,
    diagramViews,
    blueprintOnAnnotationsLoad,
    handleAnnotationClick,
    ornateViewer,
  ]);

  useEffect(() => {
    return () => {
      ornateViewer?.current?.registerFileUrlExplodeMerge(undefined);
    };
  }, [ornateViewer]);

  const saveBlueprintMutation = useSaveBlueprintMutation({
    silentErrors: true,
    onSuccess: async (saved) => {
      const liveExport = ornateViewer?.current?.export();
      // Shapes deliberately left out of this save are not a mismatch; counting them would
      // re-save forever.
      const leftOutIds = leftOutOfSaveIdsRef.current;
      const liveCount =
        liveExport?.filter((s) => !leftOutIds.has(String(s.attrs?.id ?? ""))).length ?? 0;
      const savedCount = saved.ornateShapes?.length ?? 0;
      const canvasMismatch = liveCount > 0 && liveCount !== savedCount;
      const effectiveSaved =
        canvasMismatch && liveExport
          ? {
              ...saved,
              ornateShapes: mergeSuppressedDiagramAnnotationIdsIntoExport(
                liveExport,
                saved.ornateShapes
              ),
            }
          : saved;
      if (canvasMismatch) {
        await applySaveBlueprintCacheUpdates(queryClient, effectiveSaved, {
          fallbackCreatedBy: user,
        });
      }
      setExplicitSaveInProgress(false);
      setLastSavedAt(new Date());
      markDirty(canvasMismatch);
      const mergedForRecoil = dropRemovedRuleGroups(
        withPendingRuleGraphForSave(effectiveSaved, effectiveSaved.externalId),
        effectiveSaved.externalId
      );
      structuralSaveEnableMergeRef.current = mergedForRecoil;
      lastSavedBlueprintRef.current = mergedForRecoil;
      pendingToggleOnlyRef.current = false;
      if (canvasMismatch) {
        queueMicrotask(() => {
          void onSaveRef.current();
        });
      }
    },
    onError: () => {
      setExplicitSaveInProgress(false);
    },
  });

  // Track the full rule eval cycle (cached pass + background refetch + eval loop) to pause
  // auto-save. ruleEvaluationFetchingAtom covers all three phases, so the DMS write from
  // auto-save never competes with the DMS reads the background refetch makes simultaneously.
  const isRuleEvalFetching = useRecoilValue(ruleEvaluationFetchingAtom);
  const ruleEvaluationInProgressRef = useRef(isRuleEvalFetching);
  const evalBlockedSinceRef = useRef<number | null>(null);
  useEffect(() => {
    ruleEvaluationInProgressRef.current = isRuleEvalFetching;
    if (!isRuleEvalFetching) evalBlockedSinceRef.current = null;
  }, [isRuleEvalFetching]);

  const updateAccessMutation = useUpdateAccessMutation({
    onSuccess: (_data, variables) => {
      const sharedName = sharingBlueprint?.name;
      setSharingBlueprint(null);
      showToast({
        title: sharedName ? `Sharing updated for "${sharedName}"` : "Sharing updated",
        variant: "success",
      });
      if (!variables) return;
      // Keep the open blueprint in step, so a later save doesn't write the old access back.
      const patch = (prev: BlueprintDefinition | undefined) =>
        prev && prev.externalId === variables.externalId
          ? {
              ...prev,
              accessRights: variables.accessRights ?? prev.accessRights,
              ...(variables.accessType !== undefined
                ? visibilityAccessFields({ accessType: variables.accessType })
                : {}),
            }
          : prev;
      if (blueprintForSaveRef.current) {
        blueprintForSaveRef.current = patch(blueprintForSaveRef.current);
      }
      setBlueprint(patch);
    },
  });

  log.debug("About to call useFetchBlueprintDefinition", {
    externalId,
    hasExternalId: !!externalId,
    hasBlueprintService: !!blueprintService,
  });

  const {
    data,
    dataUpdatedAt,
    isLoading,
    isFetching,
    error: queryError,
    refetch,
  } = useFetchBlueprintDefinition(externalId, { canEditAppRole });
  const blueprintDefinition = data?.definition;
  const blueprintReference = data?.reference;
  /** Unsaved changes of an earlier page load, merged into `blueprintDefinition` (see pending-save/). */
  const restoreInfo = data?.restore;
  const restoreInfoRef = useRef(restoreInfo);
  restoreInfoRef.current = restoreInfo;
  /** Restores this page already took over (finalize runs once per restore). */
  const finalizedRestoresRef = useRef(new WeakSet<object>());
  /** Latest local-draft API; set after the hook runs so earlier callbacks can reach it. */
  const pendingDraftRef = useRef<ReturnType<typeof usePendingSaveDraft> | null>(null);

  // Leaving a blueprint invalidates the cached definition so the next open refetches from DMS
  // instead of rendering a poisoned ornateShapes snapshot (annotation rects missing until refetch).
  useEffect(() => {
    if (!externalId) return;
    return () => {
      // The delete already took it off the list; refreshing could bring it back.
      if (blueprintDeletedRef.current) return;
      void queryClient.invalidateQueries({
        queryKey: getFetchBlueprintDefinitionQueryKey(externalId),
      });
    };
  }, [externalId, queryClient]);

  /** Prefer server id when loaded; fall back to route/local id so comments + pipeline key never flicker undefined between renders (that was resetting the comments query and flashing the full-screen overlay on Save). */
  const stableBlueprintExternalId = blueprintDefinition?.externalId ?? externalId;

  const commentsQuery = useBlueprintCommentsQuery(stableBlueprintExternalId);
  const commentsByShapeId = useMemo(() => commentsQuery.data ?? new Map(), [commentsQuery.data]);
  const profileMap = useProfilesMap();

  const canComment = useMemo(
    () =>
      Boolean(
        blueprint &&
          blueprintService &&
          canCommentWithAccess(blueprintService.getAccessRights(blueprint))
      ),
    [blueprint, blueprintService]
  );

  const mentionOptions = useMemo(() => {
    const fromAccess = accessRightsToMentionOptions(blueprint?.accessRights);
    const byEmail = new Map(fromAccess.map((o) => [o.email.toLowerCase(), o]));
    for (const [, list] of commentsByShapeId) {
      for (const c of list) {
        const e = c.authorEmail?.trim().toLowerCase();
        if (!e) continue;
        if (!byEmail.has(e)) {
          byEmail.set(e, { email: e, displayName: c.authorEmail.trim() || e });
        }
      }
    }
    const u = user?.email?.trim().toLowerCase();
    if (u && !byEmail.has(u)) {
      byEmail.set(u, { email: u, displayName: user?.email?.trim() || u });
    }
    return [...byEmail.values()].sort((a, b) => a.displayName.localeCompare(b.displayName));
  }, [blueprint?.accessRights, commentsByShapeId, user?.email]);

  const openCommentRootCount = useMemo(() => {
    let n = 0;
    for (const [, list] of commentsByShapeId) {
      n += list.filter((c: BlueprintComment) => !c.resolved && !c.parentCommentExternalId).length;
    }
    return n;
  }, [commentsByShapeId]);

  const commentPanelShapeIdForLabel =
    commentPanelTarget.kind === "shape" ? commentPanelTarget.shapeId : null;

  const commentPanelResourceLabel = useMemo(
    () =>
      getShapeCommentResourceLabel(
        commentPanelShapeIdForLabel,
        blueprint?.ornateShapes,
        ornateViewer?.current ?? null
      ),
    [commentPanelShapeIdForLabel, blueprint?.ornateShapes, ornateReadyGeneration]
  );

  const getThreadResourceLabel = useCallback(
    (sid: string) =>
      sid === BLUEPRINT_LEVEL_COMMENT_MAP_KEY
        ? "Blueprint comments"
        : getShapeCommentResourceLabel(sid, blueprint?.ornateShapes, ornateViewer?.current ?? null),
    [blueprint?.ornateShapes, ornateReadyGeneration]
  );

  const getOpenCommentRootsByShapeId = useCallback(() => commentsByShapeId, [commentsByShapeId]);

  const onAtlasReportSaved = useCallback(
    (report: SavedBlueprintReport) => {
      showToast({
        title: `Saved report "${report.name}"`,
        message: "Open Reports in the top bar to view it with this blueprint.",
        variant: "success",
      });
    },
    [showToast]
  );

  const pipelineKey = stableBlueprintExternalId;

  const hasFileUrlShapes = useMemo(
    () =>
      (blueprintDefinition?.ornateShapes ?? []).some(
        (s: {
          attrs?: {
            type?: string;
            fileReference?: { space?: string; externalId?: string };
          };
        }) =>
          s.attrs?.type === "FILE_URL" &&
          Boolean(s.attrs?.fileReference?.space && s.attrs?.fileReference?.externalId)
      ),
    [blueprintDefinition?.ornateShapes]
  );

  const [postCanvasResourcesReady, setPostCanvasResourcesReady] = useState(false);
  /** True after the first successful load cycle for this blueprint — avoids wedging the overlay when FILE_URL shapes are added post-load via sidebar (annotationLoadGeneration stays 0 on that path) or after save/rename when annotations do not re-fire. */
  const [hasCompletedInitialLoad, setHasCompletedInitialLoad] = useState(false);
  /**
   * Both must be true before we hide the overlay:
   *   A. postCanvasResourcesSignalledRef — Blueprint.tsx confirmed rules + TS settled
   *   B. resourcesMinDwellMetRef         — at least MIN_RESOURCES_DWELL_MS elapsed since canvas became ready
   * Using two independent conditions means fast rules don't skip the step; slow rules still clear promptly.
   */
  const MIN_RESOURCES_DWELL_MS = 1200;
  const postCanvasResourcesSignalledRef = useRef(false);
  const resourcesMinDwellMetRef = useRef(false);
  const resourcesDwellTimerRef = useRef<number | null>(null);

  const maybeRevealApp = useCallback(() => {
    if (postCanvasResourcesSignalledRef.current && resourcesMinDwellMetRef.current) {
      setPostCanvasResourcesReady(true);
      setHasCompletedInitialLoad(true);
    }
  }, []);

  const isCanvasContentReady = useMemo(
    () =>
      computeIsCanvasContentReady({
        ornateReadyGeneration,
        canvasHydrationComplete,
        hasFileUrlShapes,
        annotationsPending,
        annotationLoadGeneration,
        hasCompletedInitialLoad,
        pdfRenderGeneration,
        pdfRendersPending,
      }),
    [
      ornateReadyGeneration,
      canvasHydrationComplete,
      hasFileUrlShapes,
      annotationLoadGeneration,
      annotationsPending,
      pdfRenderGeneration,
      pdfRendersPending,
      hasCompletedInitialLoad,
    ]
  );

  isCanvasContentReadyRef.current = isCanvasContentReady;

  useLayoutEffect(() => {
    if (!isCanvasContentReady) return;
    if (resourcesDwellTimerRef.current != null) return;
    resourcesDwellTimerRef.current = window.setTimeout(() => {
      resourcesDwellTimerRef.current = null;
      resourcesMinDwellMetRef.current = true;
      maybeRevealApp();
    }, MIN_RESOURCES_DWELL_MS);
  }, [isCanvasContentReady, maybeRevealApp]);

  /** Guards the deferred initial save — fires once when isCanvasContentReady first becomes true. */
  const initialSaveDoneRef = useRef(false);
  /** Fit-to-sheets runs once per opened blueprint, so saves and refetches keep the user's view. */
  const initialFitDoneRef = useRef(false);

  useEffect(() => {
    setPostCanvasResourcesReady(false);
    setHasCompletedInitialLoad(false);
    setCanvasHydrationComplete(false);
    setAnnotationsPending(false);
    pdfRendersPendingRef.current = 0;
    setPdfRendersPending(false);
    setPdfRenderGeneration(0);
    skipServerDrawingHydrateRef.current = false;
    fileUrlSkipHydrationAttemptedRef.current = false;
    postCanvasResourcesSignalledRef.current = false;
    resourcesMinDwellMetRef.current = false;
    initialSaveDoneRef.current = false;
    initialFitDoneRef.current = false;
    canvasLoadSettledRef.current = false;
    canvasEmptiedByEditRef.current = false;
    if (resourcesDwellTimerRef.current != null) {
      window.clearTimeout(resourcesDwellTimerRef.current);
      resourcesDwellTimerRef.current = null;
    }
  }, [pipelineKey]);

  // Layout effect so the fit lands under the load overlay and before culling's first pass.
  useLayoutEffect(() => {
    if (!isCanvasContentReady || initialFitDoneRef.current) return;
    const viewer = ornateViewer?.current;
    if (!viewer) return;
    initialFitDoneRef.current = true;
    viewer.zoomToFitContent({ duration: 0 });
  }, [isCanvasContentReady, ornateViewer]);

  // Defer the initial canvas save until the overlay begins to dismiss — canvas is visible
  // to the user at this point so 4 × ~3.5s sequential DMS saves no longer block perceived load.
  useEffect(() => {
    if (!isCanvasContentReady) return;
    canvasLoadSettledRef.current = true;
    if (initialSaveDoneRef.current) return;
    initialSaveDoneRef.current = true;
    // Server snapshot already contains all diagram rects — skip canvas export + DMS save on open.
    if (skipServerDrawingHydrateRef.current) {
      return;
    }
    ornateViewer?.current?.emitSaveEvent();
  }, [isCanvasContentReady, ornateViewer]);

  // G1: Enable viewport culling when canvas content is ready
  useEffect(() => {
    const viewer = ornateViewer?.current;
    if (!viewer || !isCanvasContentReady) return;
    viewer.enableViewportCulling();
    return () => viewer.disableViewportCulling();
  }, [isCanvasContentReady, ornateViewer]);

  // Keep default diagram annotation hover wash while selected.
  useEffect(() => {
    const viewer = ornateViewer?.current;
    const stage = viewer?.stage;
    const transformer = viewer?.transformer;
    if (!stage || !transformer || !isCanvasContentReady) return;
    if (
      typeof transformer.on !== "function" ||
      typeof transformer.off !== "function" ||
      typeof transformer.nodes !== "function"
    ) {
      return;
    }
    const sync = () => setDiagramAnnotationSelection(stage, transformer.nodes());
    sync();
    transformer.on("nodes-update", sync);
    return () => {
      transformer.off("nodes-update", sync);
    };
  }, [isCanvasContentReady, ornateViewer]);

  const onPostCanvasResourcesReady = useCallback(() => {
    postCanvasResourcesSignalledRef.current = true;
    maybeRevealApp();
  }, [maybeRevealApp]);

  useEffect(() => {
    return () => {
      if (resourcesDwellTimerRef.current != null) {
        window.clearTimeout(resourcesDwellTimerRef.current);
      }
    };
  }, []);

  const waitingForDms = !queryError && !blueprintDefinition && (isLoading || isFetching);
  // After the first load only sheets being rebuilt count; background hydration stays hidden.
  const waitingAfterDms =
    !queryError &&
    Boolean(blueprintDefinition) &&
    (hasCompletedInitialLoad
      ? pdfRendersPending
      : !isCanvasContentReady || !postCanvasResourcesReady);
  const waitingForComments =
    Boolean(stableBlueprintExternalId) && commentsQuery.isLoading && !commentsQuery.isError;
  /** Saving persists the current canvas — it is not a full blueprint reload; suppress post-DMS overlay while save is in flight so a brief canvas/comments gate flicker does not cover the UI. */
  const showBlueprintLoadOverlay =
    waitingForDms ||
    (!saveBlueprintMutation.isPending &&
      !isDirtyRef.current &&
      (waitingAfterDms || waitingForComments));

  useEffect(() => {
    const id = blueprintDefinition?.externalId;
    if (!id) return;
    markBlueprintCommentsSeen(id, Date.now());
  }, [blueprintDefinition?.externalId]);

  useEffect(() => {
    const id = blueprintDefinition?.externalId;
    if (!id) return;
    try {
      const raw = sessionStorage.getItem(PENDING_COMMENT_SHAPE_SESSION_KEY);
      if (!raw) return;
      sessionStorage.removeItem(PENDING_COMMENT_SHAPE_SESSION_KEY);
      setCommentPanelTarget(
        raw === BLUEPRINT_LEVEL_COMMENT_MAP_KEY ? { kind: "hub" } : { kind: "shape", shapeId: raw }
      );
    } catch {
      /* ignore */
    }
  }, [blueprintDefinition?.externalId]);

  /** The load effect holds while restore conflicts are open; the overlay says it waits on the user. */
  const awaitingRestoreChoice = (restoreInfo?.conflicts.length ?? 0) > 0;

  const loadOverlayPhase: "dms" | "blueprint" | "resources" = !blueprintDefinition
    ? "dms"
    : !isCanvasContentReady
      ? "blueprint"
      : "resources";

  const loadOverlayActiveStep = useMemo(() => {
    if (waitingForDms || isFetching || !blueprintDefinition || waitingForComments) return 1;
    if (!canvasHydrationComplete || isDoLoadInProgress) return 2;
    if (pdfRendersPending || annotationsPending || !isCanvasContentReady) return 3;
    if (!postCanvasResourcesReady) return 4;
    return 5;
  }, [
    waitingForDms,
    isFetching,
    blueprintDefinition,
    waitingForComments,
    canvasHydrationComplete,
    isDoLoadInProgress,
    pdfRendersPending,
    annotationsPending,
    isCanvasContentReady,
    postCanvasResourcesReady,
  ]);

  log.debug("Query result", {
    hasData: !!data,
    isLoading,
    hasError: !!queryError,
    error: queryError,
    hasBlueprintDefinition: !!blueprintDefinition,
    externalId,
  });

  // Check for access error
  const isAccessError = queryError?.message?.includes("do not have access");
  // Might need to use this later
  const [_, setShapes] = useState<OrnateExport>();

  // Track dirty state when blueprint changes due to user edits.
  // lastSavedBlueprintRef is kept in sync with the server-loaded value so
  // the initial CDF load does NOT incorrectly mark the blueprint as dirty.
  // A change that only flips rule group, bundle or rule switches is view state: it is never
  // written to DMS, so it must not mark dirty. A toggle that also assigns the group to shapes
  // changes `shapeRuleGroups`, which is an edit like any other.
  // Only an actual change counts: a re-run with the same value (StrictMode, remount with the
  // previous visit's blueprint still in Recoil) is not an edit.
  const dirtyTrackedBlueprintRef = useRef(blueprint);
  useEffect(() => {
    const previous = dirtyTrackedBlueprintRef.current;
    dirtyTrackedBlueprintRef.current = blueprint;
    if (
      previous !== blueprint &&
      blueprint &&
      lastSavedBlueprintRef.current &&
      blueprint !== lastSavedBlueprintRef.current &&
      !isToggleOnlyChange(previous, blueprint)
    ) {
      markDirty(true);
    }
  }, [blueprint]);

  // RuleGroupsDrawer structural saves use a separate mutation instance — clear dirty only when
  // the saved snapshot is still the active blueprint object (canvas edits create a new reference).
  useEffect(() => {
    onDrawerStructuralSaveSuccessRef.current = (saved) => {
      const current = blueprintForSaveRef.current;
      if (!current || saved.externalId !== current.externalId) return;
      markDirty(false);
      setLastSavedAt(new Date());
      lastSavedBlueprintRef.current = saved;
      // The draft is confirmed for the change number the save started at: edits made while it
      // ran are not in it, and their draft stays.
      pendingDraftRef.current?.onSaveConfirmed(
        saved,
        [...leftOutOfSaveIdsRef.current],
        drawerSaveStartSeq.get(saved) ?? changeSeqRef.current
      );
    };
    pageChangeSeqSource.current = () => changeSeqRef.current;
    return () => {
      onDrawerStructuralSaveSuccessRef.current = null;
      pageChangeSeqSource.current = null;
    };
  }, []);

  const focusShapeOnCanvas = (shapeId: string, options?: { fileDocument?: boolean }) => {
    const viewer = ornateViewer?.current;
    if (!viewer) return;
    const idStr = String(shapeId);
    const node = viewer.getNodeById(idStr, { silent: true });
    if (!node) {
      log.warn(`focusShapeOnCanvas: could not find shape ${idStr}`);
      return;
    }
    const isFileUrl = node.attrs?.type === "FILE_URL";
    viewer.zoomToNode(node, {
      scale: CLICK_ZOOM_SCALE,
      anchor: options?.fileDocument || isFileUrl ? "top-left" : "center",
      padding: CLICK_ZOOM_PADDING,
    });
    viewer.transformer.setSelectedNodes([node as never]);
  };

  const onExistingFileClicked = (fileReference: string | number) => {
    if (typeof fileReference === "string") {
      focusShapeOnCanvas(fileReference, { fileDocument: true });
      return;
    }
    if (!blueprint) return;
    const fileShape = blueprint.ornateShapes.find((shape) => {
      if (shape.attrs?.type !== "FILE_URL") {
        return false;
      }
      const ref = shape.attrs?.fileReference;
      if (!ref) {
        return false;
      }
      const refId = Number(ref.id);
      return Number.isFinite(refId) && refId !== 0 && refId === fileReference;
    });
    if (fileShape !== undefined) {
      focusShapeOnCanvas(String(fileShape.attrs.id), { fileDocument: true });
    }
  };
  const onShapeClicked = (shapeId: string) => {
    focusShapeOnCanvas(shapeId);
  };

  const onExistingAssetClicked = ({ id }: Asset) => {
    const annotation = annotationLabels.find((x) => x.metadata?.assetId === id);
    if (annotation !== undefined) {
      ornateViewer?.current?.zoomToID(annotation.id);
    }
  };

  /** Tick bumped on every SAVE_EVENT and annotation-load completion so shapesInCanvas memo re-runs. */
  const [canvasTick, setCanvasTick] = useState(0);
  const shapesInCanvas = useMemo(() => {
    const children = ornateViewer?.current?.layers.main.children ?? [];
    return children.filter(
      (node): node is Konva.Shape =>
        node instanceof Konva.Shape && SUPPORTED_SHAPE_TYPES.includes(node.attrs.type)
    );
  }, [canvasTick, ornateReadyGeneration, annotationLoadGeneration]);

  useEffect(() => {
    if (!blueprintDefinition) {
      log.debug("No blueprint definition yet");
      return;
    }

    const blueprintKey = blueprintDefinition.externalId ?? externalId;
    if (prevBlueprintExternalIdRef.current !== blueprintKey) {
      clearPendingRuleGraphRefsOnBlueprintSwitch();
      lastLoadedOrnateShapesSignatureRef.current = null;
      doLoadInProgressRef.current = false;
      setIsDoLoadInProgress(false);
      fileUrlSkipHydrationAttemptedRef.current = false;
      poisonedTsCacheRefetchAttemptedRef.current = false;
      poisonedFlatCacheRefetchAttemptedRef.current = false;
      prevBlueprintExternalIdRef.current = blueprintKey;
      lastAppliedServerDefinitionDataUpdatedAtRef.current = 0;
      canvasEmptiedByEditRef.current = false;
    }

    if (isFetching) return; // wait for network; cache hit must not hydrate canvas or Recoil
    // Unsaved changes of an earlier session clash with newer changes: nothing is applied until
    // the user has chosen (the dialog resolves the conflicts and updates the definition).
    if (restoreInfoRef.current && restoreInfoRef.current.conflicts.length > 0) {
      return;
    }

    const ornateShapesForLoad = blueprintDefinition.ornateShapes ?? [];
    const ornateTsInDefinition = collectCanvasTsExternalIds(ornateShapesForLoad).size;
    const ornateFlatInDefinition = flattenOrnateExport(ornateShapesForLoad).length;
    const networkTsCount = latestBlueprintNetworkTsCount(blueprintKey);
    const networkFlatCount = latestBlueprintNetworkFlatShapeCount(blueprintKey);
    if (
      networkTsCount != null &&
      networkTsCount > ornateTsInDefinition &&
      !poisonedTsCacheRefetchAttemptedRef.current
    ) {
      poisonedTsCacheRefetchAttemptedRef.current = true;
      void refetch();
      return;
    }
    if (
      networkFlatCount != null &&
      networkFlatCount > ornateFlatInDefinition &&
      !poisonedFlatCacheRefetchAttemptedRef.current
    ) {
      poisonedFlatCacheRefetchAttemptedRef.current = true;
      void refetch();
      return;
    }

    log.debug("Loading blueprint definition into state", {
      name: blueprintDefinition.name,
      externalId: blueprintDefinition.externalId,
      shapesCount: blueprintDefinition.ornateShapes?.length || 0,
      tagsCount: blueprintDefinition.timeSeriesTags?.length || 0,
      hasViewer: !!ornateViewer?.current,
    });

    // Prime the "last saved" ref so the initial load is not treated as a
    // user edit — autosave must not fire 30 s after the first page load.
    // Which rule groups, bundles and rules are on is this user's view state, never what the
    // blueprint was saved with. On first load or blueprint switch the state this user left is
    // restored (everything off when there is none), so the first setBlueprint below already
    // carries it and no evaluation pass ever runs on other flags. On a refetch of the SAME
    // blueprint (e.g. post-save invalidation), the current Recoil state stays: Recoil is the one
    // source of the flags; a structural drawer save (Create with AI, import) only adds the groups
    // and rules Recoil does not hold yet, which start on as the user created them.
    // Use blueprintForSaveRef (a live ref updated every render) rather than the closure-captured
    // `blueprint` value, which may be stale when this effect fires for a post-save refetch.
    const enableMergeFromStructuralSave = structuralSaveEnableMergeRef.current;
    const pendingGraphSource = pendingRuleGraphSnapshotRef.current;
    const pendingGraph = pendingRuleGraphMatchesBlueprint(
      pendingGraphSource,
      { externalId: blueprintKey } as BlueprintDefinition,
      blueprintKey
    )
      ? dropRemovedRuleGroups(pendingGraphSource, blueprintKey)
      : null;
    const structuralForMerge =
      enableMergeFromStructuralSave &&
      pendingRuleGraphMatchesBlueprint(
        enableMergeFromStructuralSave,
        { externalId: blueprintKey } as BlueprintDefinition,
        blueprintKey
      )
        ? dropRemovedRuleGroups(enableMergeFromStructuralSave, blueprintKey)
        : null;
    const liveRecoil = blueprintForSaveRef.current;
    const liveBlueprint =
      liveRecoil?.externalId != null && liveRecoil.externalId !== blueprintKey
        ? liveRecoil
        : dropRemovedRuleGroups(
            mergeLiveRuleToggleSource(liveRecoil, structuralForMerge, pendingGraph),
            blueprintKey
          );
    const isFirstLoadForThisBlueprint =
      lastAppliedServerDefinitionDataUpdatedAtRef.current === 0 ||
      (liveBlueprint?.externalId != null && liveBlueprint.externalId !== blueprintKey);
    const serverSnapshotIsNew =
      dataUpdatedAt !== lastAppliedServerDefinitionDataUpdatedAtRef.current;
    // The definition is only fetched once the blueprint service exists, and the service is built
    // from the signed-in user, so the identity is known when a definition arrives: nothing flips
    // later. Without one (or without storage) everything starts off.
    const toggleScope = ruleToggleScope(client, user, blueprintKey);
    // A group the user deleted can still be in a snapshot that was fetched before the delete
    // was saved. It stays out; once a saved removal is gone from a snapshot the record ends.
    const serverDefinition = dropRemovedRuleGroups(blueprintDefinition, blueprintKey);
    if (serverSnapshotIsNew) {
      settleRemovedGroups(
        blueprintKey,
        new Set((blueprintDefinition.ruleGroups ?? []).map((g) => g.id))
      );
    }
    const withServerRuleGraph = serverSnapshotIsNew
      ? applyDefaultEnableToBlueprint(
          serverDefinition,
          liveBlueprint,
          isFirstLoadForThisBlueprint,
          toggleScope ? readRuleToggles(toggleScope) : null
        )
      : serverDefinition;
    // A rule change made in the drawer is saved after the evaluation settles. A snapshot that
    // lands before that still has the old rule graph: it would bring back a deleted rule or drop
    // an imported group. While that save is pending the local rule graph (Recoil plus the
    // drawer's snapshot, flags as Recoil holds them) stays; the canvas is applied as always.
    const keepLocalRuleGraph =
      serverSnapshotIsNew &&
      drawerStructuralSavePendingRef.current &&
      pendingGraph != null &&
      liveBlueprint != null &&
      liveBlueprint.externalId === blueprintKey;
    const withDefaultEnable: BlueprintDefinition = keepLocalRuleGraph
      ? {
          ...withServerRuleGraph,
          ruleGroups: liveBlueprint.ruleGroups,
          ruleBundles: liveBlueprint.ruleBundles,
          shapeRuleGroups: liveBlueprint.shapeRuleGroups,
        }
      : withServerRuleGraph;
    if (serverSnapshotIsNew) {
      // If the user has unsaved edits, preserve local state rather than letting
      // a focus-triggered refetch overwrite rule groups created while the tab was idle.
      // The save-on-blur and auto-save interval will flush local changes shortly.
      // Do not advance lastApplied — the same (or a newer) snapshot must be re-evaluated
      // after isDirty clears (e.g. rename save finishing while the save-guard dialog is open).
      if (isDirtyRef.current && blueprint) {
        log.warn("Server snapshot received while local state is dirty; preserving local edits", {
          externalId: blueprintDefinition.externalId,
          localRuleGroups: blueprint.ruleGroups?.length ?? 0,
          serverRuleGroups: withDefaultEnable.ruleGroups?.length ?? 0,
        });
        return;
      }

      lastAppliedServerDefinitionDataUpdatedAtRef.current = dataUpdatedAt;

      if (
        enableMergeFromStructuralSave &&
        pendingRuleGraphMatchesBlueprint(
          enableMergeFromStructuralSave,
          { externalId: blueprintKey } as BlueprintDefinition,
          blueprintKey
        )
      ) {
        structuralSaveEnableMergeRef.current = null;
      }

      // Prefer the in-memory name when DMS eventual consistency returns a stale title
      // (common right after rename save while navigation is blocked), but only when
      // the in-memory blueprint belongs to this route's blueprint key.
      const liveName =
        blueprintForSaveRef.current?.externalId === blueprintKey
          ? blueprintForSaveRef.current?.name
          : undefined;
      const snapshotToApply =
        liveName &&
        liveName !== withDefaultEnable.name &&
        (savePendingRef.current || lastSavedBlueprintRef.current?.name === liveName)
          ? { ...withDefaultEnable, name: liveName }
          : withDefaultEnable;

      const liveExportOnSnapshot = ornateViewer?.current?.export();
      const liveCountOnSnapshot = liveExportOnSnapshot?.length ?? 0;
      const snapshotShapeCount = snapshotToApply.ornateShapes?.length ?? 0;
      if (
        (liveCountOnSnapshot > 0 || canvasEmptiedByEditRef.current) &&
        liveCountOnSnapshot !== snapshotShapeCount
      ) {
        markDirty(true);
      } else {
        lastSavedBlueprintRef.current = snapshotToApply;
        setBlueprint(snapshotToApply);
        // These are the switches this tab shows now: what it stores later is what the user changes.
        rememberRuleToggles(toggleScope, snapshotToApply);
        setShapes(snapshotToApply.ornateShapes);
        // What DMS holds, for the local draft's "who changed what" comparison. After a restore
        // that is the server state the changes were merged onto, not the merged result.
        const restoring = restoreInfoRef.current;
        const serverState = restoring?.server ?? blueprintDefinition;
        pendingDraftRef.current?.setServerBase(
          isMissingBlueprint(serverState) ? null : serverState
        );
        if (restoring && !finalizedRestoresRef.current.has(restoring)) {
          finalizedRestoresRef.current.add(restoring);
          // The restored changes are unsaved: mark them dirty right away so a refetch cannot
          // replace them, and let autosave write them once the canvas is ready. Only a draft
          // holding the user's own change is a user edit; one left by a housekeeping save that a
          // page change cut off is saved as housekeeping, so opening never moves "Last edited".
          if (draftsHoldUserEdit(restoring.drafts)) markUserEditRef.current();
          markDirty(true);
          void pendingDraftRef.current?.finalizeRestore(restoring, snapshotToApply);
          showToast({
            title: `Restored ${restoring.restoredCount} unsaved change${restoring.restoredCount === 1 ? "" : "s"} from your last session`,
            variant: "info",
            dedupeKey: "blueprint-draft-restored",
          });
        }
      }
    }

    if (!ornateViewer?.current) {
      log.debug("Ornate viewer not ready yet, will load shapes when viewer is ready");
      return;
    }

    const viewer = ornateViewer.current;
    const liveExport = viewer.export() ?? [];
    const liveSig = shapesSignature(liveExport);
    const ornateShapes = canvasEmptiedByEditRef.current
      ? liveExport
      : isDirtyRef.current && (blueprintForSaveRef.current?.ornateShapes?.length ?? 0) > 0
        ? (blueprintForSaveRef.current?.ornateShapes ?? [])
        : (blueprintDefinition.ornateShapes ?? []);
    const ornateShapesSignature = shapesSignature(ornateShapes);

    // Canvas edit (delete/draw) updates lastLoaded via SAVE_EVENT before isDirty useEffect runs.
    // Block stale server snapshot from re-importing shapes the user just removed.
    if (
      liveExport.length > 0 &&
      lastLoadedOrnateShapesSignatureRef.current === liveSig &&
      ornateShapesSignature !== liveSig
    ) {
      markDirty(true);
      return;
    }
    if (
      liveExport.length > 0 &&
      ornateShapes.length > liveExport.length &&
      lastLoadedOrnateShapesSignatureRef.current === liveSig
    ) {
      markDirty(true);
      return;
    }

    if (lastLoadedOrnateShapesSignatureRef.current !== ornateShapesSignature) {
      if (annotationLoadsPendingRef.current > 0) {
        setCanvasHydrationComplete(false);
      } else {
        if (ornateShapes.length > 0) {
          if (doLoadInProgressRef.current) {
            log.debug("doLoad already in progress — skipping concurrent execution");
            return;
          }
          log.debug("Loading shapes into canvas", {
            shapesCount: ornateShapes.length,
          });

          const doLoad = async () => {
            const ornateTsCount = collectCanvasTsExternalIds(ornateShapes).size;
            const canvasTsBefore = collectCanvasTsExternalIds(viewer.export()).size;
            const tsShapesHydrated = ornateTsCount === 0 || canvasTsBefore >= ornateTsCount;
            // Pre-fetch annotations for all FILE_URL shapes in parallel (fan-out)
            // to avoid sequential per-file round trips.
            const fileShapes = ornateShapes.filter((s: { attrs: Record<string, unknown> }) =>
              isFileURLAttrsForAnnotations(s.attrs)
            ) as Array<{ attrs: Record<string, unknown> }>;
            const prefetchedAnnotations = new Map<string, OrnateFileAnnotation[]>();
            const otherShapesEarly = ornateShapes.filter(
              (s: { attrs: Record<string, unknown> }) => (s.attrs?.type as string) !== "FILE_URL"
            );
            const skipAnnotationsOnLoadEarly = otherShapesEarly.some(
              (s: { attrs?: Record<string, unknown> }) => s.attrs?.name === "drawing"
            );
            if (!skipAnnotationsOnLoadEarly && fileShapes.length > 0) {
              const annotationFetcher = getAnnotationsFromCDF(client, diagramViews);
              const uniqueFileConfigs = new Map<string, OrnateFileURLConfig>();
              for (const shape of fileShapes) {
                const attrs = shape.attrs as Record<string, unknown>;
                const config = ornateAttrsToAnnotationFileURLConfig(attrs);
                const ref = isFileURLAttrsForAnnotations(attrs) ? attrs.fileReference : undefined;
                const key = ref?.space && ref?.externalId ? `${ref.space}/${ref.externalId}` : "";
                if (config && key && !uniqueFileConfigs.has(key)) {
                  uniqueFileConfigs.set(key, config);
                }
              }

              const results = await runPooled(
                [...uniqueFileConfigs.entries()],
                ANNOTATION_PREFETCH_CONCURRENCY,
                async ([key, config]) => {
                  try {
                    const annotations = await annotationFetcher(config);
                    return { key, annotations };
                  } catch {
                    return { key, annotations: [] as OrnateFileAnnotation[] };
                  }
                }
              );
              for (const { key, annotations } of results) {
                prefetchedAnnotations.set(key, annotations);
              }
              log.debug("Pre-fetched annotations for unique files", {
                fileShapeCount: fileShapes.length,
                uniqueFileCount: uniqueFileConfigs.size,
              });
            }

            /** Synchronous lookup so each FileURL shape skips its own HTTP call. */
            const prefetchedGetAnnotationsFunc = (
              config: OrnateFileURLConfig
            ): Promise<OrnateFileAnnotation[]> => {
              const ref = config.fileReference;
              if (ref?.space && ref?.externalId) {
                const key = `${ref.space}/${ref.externalId}`;
                const cached = prefetchedAnnotations.get(key);
                if (cached !== undefined) return Promise.resolve(cached);
              }
              return getAnnotationsFromCDF(client, diagramViews)(config);
            };
            stampSuppressedDiagramAnnotationsFromOrnateShapes(viewer.stage, ornateShapes);
            // Replicate loadIfNeeded deduplication: skip if canvas already contains all shapes.
            // Preserves dynamically-added annotation rects not yet in the server snapshot.
            const incomingIds = new Set(
              ornateShapes
                .map((s: { attrs: Record<string, unknown> }) => s.attrs?.id as string | undefined)
                .filter((id): id is string => typeof id === "string" && id.length > 0)
            );
            const existingIds = new Set(
              viewer.layers.main
                .getChildren()
                .filter((c) => !c.attrs.preventSerialize)
                .map((c) => String(c.id()))
                .filter((id) => id.length > 0)
            );
            const fileUrlShapes = ornateShapes.filter(
              (s: { attrs: Record<string, unknown> }) => (s.attrs?.type as string) === "FILE_URL"
            );
            const otherShapes = ornateShapes.filter(
              (s: { attrs: Record<string, unknown> }) => (s.attrs?.type as string) !== "FILE_URL"
            );
            const skipAnnotationsOnLoad = skipAnnotationsOnLoadEarly;
            skipServerDrawingHydrateRef.current = skipAnnotationsOnLoad;
            const fileUrlSpecifics = {
              fileUrl: {
                getURLFunc: getFileFromCDF(client),
                getAnnotationsFunc: prefetchedGetAnnotationsFunc,
                onAnnotationsLoad: blueprintOnAnnotationsLoad,
                onAnnotationClick: handleAnnotationClick,
                onLoadListeners: [onFileUrlRenderSettled],
                onErrorListeners: [() => onFileUrlRenderSettled()],
                initialCap: initialCapForBackgroundFileCount(fileUrlShapes.length),
                skipAnnotationsOnLoad,
              },
            };

            const allDrawableIdsPresent =
              incomingIds.size > 0 && [...incomingIds].every((id) => existingIds.has(id));
            const fileUrlsHydrated = fileUrlShapesFullyHydratedOnCanvas(
              viewer.layers.main,
              fileUrlShapes
            );
            const canvasIsSuperset = allDrawableIdsPresent && fileUrlsHydrated && tsShapesHydrated;

            if (
              skipAnnotationsOnLoad &&
              allDrawableIdsPresent &&
              fileUrlsHydrated &&
              tsShapesHydrated
            ) {
              skipServerDrawingHydrateRef.current = true;
              restyleLegacyDiagramAnnotationMarkersOnStage(viewer.stage);
              lastLoadedOrnateShapesSignatureRef.current = ornateShapesSignature;
              return;
            }

            if (canvasIsSuperset && hasFileUrlShapes) {
              pdfRendersPendingRef.current = 0;
              setPdfRendersPending(false);
              setPdfRenderGeneration((n) => n + 1);
            }

            if (!allDrawableIdsPresent) {
              if (fileUrlShapes.length > 0) {
                pdfRendersPendingRef.current = fileUrlShapes.length;
                setPdfRendersPending(true);
              } else if (hasFileUrlShapes) {
                setPdfRenderGeneration((n) => n + 1);
              }

              // Load FILE_URL shapes first so PDF download requests can start immediately.
              // Yielding after reset+import of ~5 shapes breaks the ~20s main-thread blockage
              // that was preventing getDownloadUrls from executing until all 5k shapes were created.
              viewer.load(fileUrlShapes, fileUrlSpecifics);
              await new Promise<void>((resolve) => setTimeout(resolve, 0));

              // Batch-import remaining shapes in smaller chunks — 500-node batches block
              // the main thread for seconds on blueprints with 1k+ persisted rects.
              const BATCH_SIZE = 150;
              for (let i = 0; i < otherShapes.length; i += BATCH_SIZE) {
                viewer.import(otherShapes.slice(i, i + BATCH_SIZE));
                if (i + BATCH_SIZE < otherShapes.length) {
                  await new Promise<void>((resolve) => setTimeout(resolve, 0));
                }
              }
              // Arranged blueprints persist `zOrder`; sort once after the files-first import.
              // Legacy blueprints (no keys) are untouched and keep today's order.
              viewer.sortByZOrder();
            } else if (!fileUrlsHydrated) {
              const hydrateCount = viewer.importFileUrlShapesNeedingHydration(
                fileUrlShapes,
                fileUrlSpecifics
              );
              if (hydrateCount > 0) {
                pdfRendersPendingRef.current = hydrateCount;
                setPdfRendersPending(true);
              } else if (hasFileUrlShapes) {
                setPdfRenderGeneration((n) => n + 1);
              }
            } else if (!tsShapesHydrated) {
              const missingTsShapes = flattenOrnateExport(ornateShapes).filter((node) => {
                const ext = node.attrs?.coreTimeseriesExternalId;
                const id = node.attrs?.id;
                if (ext == null || String(ext).trim() === "") return false;
                if (typeof id !== "string" || id.length === 0) return true;
                return !existingIds.has(id);
              });
              if (missingTsShapes.length > 0) {
                viewer.import(missingTsShapes);
              }
            }

            warnIfShapesMissingTypeAfterLoad(viewer);
            restyleLegacyDiagramAnnotationMarkersOnStage(viewer.stage);

            if (!skipAnnotationsOnLoad) {
              viewer.stage?.find(".drawing").forEach((node) => {
                if (!node.attrs?.coreTimeseriesExternalId) return;
                if (node.opacity() !== 1) {
                  node.opacity(1);
                }
              });
            }

            const fileUrlsHydratedAfterLoad = fileUrlShapesFullyHydratedOnCanvas(
              viewer.layers.main,
              fileUrlShapes
            );
            const pdfPipelineStarted =
              fileUrlShapes.length === 0 ||
              fileUrlsHydratedAfterLoad ||
              pdfRendersPendingRef.current > 0;

            if (skipAnnotationsOnLoad) {
              if (pdfPipelineStarted) {
                lastLoadedOrnateShapesSignatureRef.current = ornateShapesSignature;
              }
            } else {
              setBlueprint((prev) => {
                const exported = mergeSuppressedDiagramAnnotationIdsIntoExport(
                  viewer.export() ?? [],
                  blueprintDefinition.ornateShapes,
                  prev?.ornateShapes
                );
                const sameBlueprint =
                  prev &&
                  (prev.externalId === blueprintDefinition.externalId ||
                    prev.externalId === externalId);
                if (sameBlueprint) {
                  const next = {
                    ...blueprintDefinition,
                    ornateShapes: exported,
                    shapeRuleGroups: prev.shapeRuleGroups ?? blueprintDefinition.shapeRuleGroups,
                    ruleGroups: prev.ruleGroups ?? blueprintDefinition.ruleGroups,
                    ruleBundles: prev.ruleBundles ?? blueprintDefinition.ruleBundles,
                    defaultStyleAttributesByOrnateShapeId:
                      viewer.defaultStyleAttributesByOrnateShapeId ??
                      prev.defaultStyleAttributesByOrnateShapeId ??
                      blueprintDefinition.defaultStyleAttributesByOrnateShapeId,
                  };
                  if (
                    prev.ruleGroups?.length === next.ruleGroups?.length &&
                    prev.ruleBundles?.length === next.ruleBundles?.length &&
                    Object.keys(prev.shapeRuleGroups ?? {}).length ===
                      Object.keys(next.shapeRuleGroups ?? {}).length &&
                    prev.backgroundFilesData?.length === next.backgroundFilesData?.length
                  ) {
                    return prev;
                  }
                  return next;
                }
                return {
                  ...blueprintDefinition,
                  ornateShapes: exported,
                };
              });

              if (pdfPipelineStarted) {
                lastLoadedOrnateShapesSignatureRef.current = ornateShapesSignature;
              }
            }

            // Rule eval refetches when `ruleEvaluationQueryKey` changes (shapes export above).
            // Do not dispatch trigger-evaluation here — it caused a redundant second fetch on load.

            log.debug("Successfully loaded shapes into canvas");
          }; // end doLoad

          doLoadInProgressRef.current = true;
          setIsDoLoadInProgress(true);
          void doLoad()
            .catch((error) => {
              log.error("Error loading shapes into canvas:", error);
            })
            .finally(() => {
              doLoadInProgressRef.current = false;
              setIsDoLoadInProgress(false);
              // The viewer was replaced while loading (a remount destroys the one loaded
              // into): forget the load so the live viewer gets the shapes.
              if (ornateViewer?.current !== viewer) {
                lastLoadedOrnateShapesSignatureRef.current = null;
                skipServerDrawingHydrateRef.current = false;
                setOrnateReadyGeneration((n) => n + 1);
                return;
              }
              setCanvasHydrationComplete(true);
            });
        } else {
          log.debug("No shapes to load (empty or new blueprint)");
          const canvasHasShapes = viewer.layers.main
            .getChildren()
            .some((child) => !child.attrs.preventSerialize);
          // Emptied by an edit: resetting would put a history barrier in front of its undo.
          if (!canvasHasShapes && !canvasEmptiedByEditRef.current) {
            viewer.reset();
          }
          lastLoadedOrnateShapesSignatureRef.current = ornateShapesSignature;
          setCanvasHydrationComplete(true);
        }
      }
      // When annotationLoadsPendingRef > 0, defer advancing lastLoaded signature until pending hits 0
      // (annotationLoadGeneration will re-run this effect).
    } else {
      const ornateTsOnSkip = collectCanvasTsExternalIds(ornateShapes).size;
      const canvasTsOnSkip = collectCanvasTsExternalIds(viewer.export()).size;
      const fileUrlShapesOnSkip = ornateShapes.filter(
        (s: { attrs: Record<string, unknown> }) => (s.attrs?.type as string) === "FILE_URL"
      );
      const fileUrlsHydratedOnSkip = fileUrlShapesFullyHydratedOnCanvas(
        viewer.layers.main,
        fileUrlShapesOnSkip
      );
      // Sheets restored by undo load on their own, outside the page's render counter.
      const pdfLoadInFlight =
        doLoadInProgressRef.current ||
        pdfRendersPendingRef.current > 0 ||
        fileUrlShapesLoadingOnCanvas(viewer.layers.main, fileUrlShapesOnSkip);

      if (fileUrlsHydratedOnSkip && hasFileUrlShapes) {
        fileUrlSkipHydrationAttemptedRef.current = false;
        viewer.layers.main.batchDraw();
        pdfRendersPendingRef.current = 0;
        setPdfRendersPending(false);
        setPdfRenderGeneration((n) => n + 1);
      } else if (
        !fileUrlsHydratedOnSkip &&
        fileUrlShapesOnSkip.length > 0 &&
        !pdfLoadInFlight &&
        !doLoadInProgressRef.current &&
        !fileUrlSkipHydrationAttemptedRef.current
      ) {
        fileUrlSkipHydrationAttemptedRef.current = true;
        const fileUrlIdsOnSkip = fileUrlShapesOnSkip
          .map((s: { attrs?: { id?: string } }) => s.attrs?.id)
          .filter((id): id is string => typeof id === "string" && id.length > 0);
        const allFileUrlNodesOnCanvas =
          fileUrlIdsOnSkip.length > 0 &&
          fileUrlIdsOnSkip.every((id) => Boolean(viewer.layers.main.findOne(`#${id}`)));
        const waitForInFlightPdfLoads = shouldWaitForInFlightPdfLoads({
          isDirty: isDirtyRef.current,
          allFileUrlNodesOnCanvas,
          pdfLoadInFlight,
        });

        if (!waitForInFlightPdfLoads) {
          const skipAnnotationsOnSkip = ornateShapes.some(
            (s: { attrs?: Record<string, unknown> }) =>
              (s.attrs?.type as string) !== "FILE_URL" && s.attrs?.name === "drawing"
          );
          const fileUrlSpecificsOnSkip = {
            fileUrl: {
              getURLFunc: getFileFromCDF(client),
              getAnnotationsFunc: getAnnotationsFromCDF(client, diagramViews),
              onAnnotationsLoad: blueprintOnAnnotationsLoad,
              onAnnotationClick: handleAnnotationClick,
              onLoadListeners: [onFileUrlRenderSettled],
              onErrorListeners: [() => onFileUrlRenderSettled()],
              initialCap: initialCapForBackgroundFileCount(fileUrlShapesOnSkip.length),
              skipAnnotationsOnLoad: skipAnnotationsOnSkip,
            },
          };
          const hydrateCount = viewer.importFileUrlShapesNeedingHydration(
            fileUrlShapesOnSkip,
            fileUrlSpecificsOnSkip
          );
          if (hydrateCount > 0) {
            pdfRendersPendingRef.current = hydrateCount;
            setPdfRendersPending(true);
            lastLoadedOrnateShapesSignatureRef.current = ornateShapesSignature;
          } else if (hasFileUrlShapes) {
            setPdfRenderGeneration((n) => n + 1);
          }
        }
      } else if (
        ornateTsOnSkip > 0 &&
        canvasTsOnSkip < ornateTsOnSkip &&
        !doLoadInProgressRef.current
      ) {
        const existingIdsOnSkip = new Set(
          viewer.layers.main
            .getChildren()
            .filter((c) => !c.attrs.preventSerialize)
            .map((c) => String(c.id()))
            .filter((id) => id.length > 0)
        );
        const missingTsOnSkip = flattenOrnateExport(ornateShapes).filter((node) => {
          const ext = node.attrs?.coreTimeseriesExternalId;
          const id = node.attrs?.id;
          if (ext == null || String(ext).trim() === "") return false;
          if (typeof id !== "string" || id.length === 0) return true;
          return !existingIdsOnSkip.has(id);
        });
        if (missingTsOnSkip.length > 0) {
          viewer.import(missingTsOnSkip);
        }
      }

      setCanvasHydrationComplete(true);
    }

    if (blueprintDefinition?.defaultStyleAttributesByOrnateShapeId !== undefined) {
      const migratedDefaultStyles = migrateLegacyAnnotationDefaultStyles(
        blueprintDefinition.defaultStyleAttributesByOrnateShapeId
      );
      log.debug("Applying default style attributes", {
        count: Object.keys(migratedDefaultStyles ?? {}).length,
      });

      restyleLegacyDiagramAnnotationMarkersOnStage(ornateViewer.current?.stage);

      Object.entries(migratedDefaultStyles ?? {}).forEach(([shapeId, style]: [string, any]) => {
        ornateViewer.current?.updateDefaultStyleAttribute(shapeId, style);
      });
    }
  }, [
    blueprintDefinition,
    blueprintOnAnnotationsLoad,
    onFileUrlRenderSettled,
    hasFileUrlShapes,
    dataUpdatedAt,
    isFetching,
    ornateReadyGeneration,
    annotationLoadGeneration,
    client,
    diagramViews,
    externalId,
    handleAnnotationClick,
    ornateViewer,
    refetch,
    setAnnotationLabels,
    setBlueprint,
  ]);

  // No need to check for externalId since we always generate one
  // useEffect removed - externalId is now always defined

  // Last-saved tick moved into TopBarComponent to avoid re-rendering all of BlueprintPage every 30s.

  const onSave = useCallback(
    async (nextBlueprint?: BlueprintDefinition, options?: OnSaveOptions): Promise<boolean> => {
      if (blueprintDeletedRef.current || archivedSaveRef.current) return false;
      const blocked = (reason: string): false => {
        saveBlockReasonRef.current = reason;
        setSaveBlockReason(reason);
        setSaveBlockTick((n) => n + 1);
        return false;
      };
      const loadingReason = (): string => {
        const pages = pdfRendersPendingRef.current;
        if (pages > 0) return "Getting pages ready";
        if (annotationLoadsPendingRef.current > 0) return "Getting annotations ready";
        return "Getting pages ready";
      };
      if (drawerStructuralSavePendingRef.current) {
        return blocked("Saving rule changes");
      }
      // Skip saving during rule evaluation to avoid DMS write competing with eval DMS reads.
      // If evaluation has blocked saving for more than 8 s, proceed as if skipEvalWait.
      if (ruleEvaluationInProgressRef.current && !options?.skipEvalWait) {
        const now = Date.now();
        if (evalBlockedSinceRef.current === null) {
          evalBlockedSinceRef.current = now;
        }
        if (now - evalBlockedSinceRef.current <= 8000) {
          return blocked("Getting rules ready");
        }
      } else if (!ruleEvaluationInProgressRef.current) {
        evalBlockedSinceRef.current = null;
      }
      const latestBlueprint = blueprintForSaveRef.current;
      if (!nextBlueprint && !latestBlueprint) {
        return blocked("Getting pages ready");
      }
      if (!externalId) {
        return blocked("Getting pages ready");
      }
      if (ruleLibraryImportLock > 0) {
        return blocked("Importing rules");
      } // Import writes DMS before Recoil — skip autosave until persist completes
      if (!ornateViewer?.current) {
        return blocked("Getting blueprint ready");
      } // Viewer not ready — skip to avoid saving empty canvas
      if (!canWriteBlueprintRef.current) {
        return blocked(NO_EDIT_ACCESS_REASON);
      }
      const exportedShapes = ornateViewer.current.export();
      const exportFailedIds = ornateViewer.current.takeExportFailedIds?.() ?? [];
      const saveBase = (nextBlueprint || latestBlueprint) as BlueprintDefinition;
      const base = dropRemovedRuleGroups(withPendingRuleGraphForSave(saveBase, externalId));
      // Completeness guards (empty export, shrunken flat count, dropped time series, zero-rule
      // graph) live in export-guard.ts so the local draft writer applies the very same rules.
      const guard = checkExportComplete({
        externalId,
        exportedShapes,
        exportFailedCount: exportFailedIds.length,
        base,
        lastSaved: lastSavedBlueprintRef.current,
        canvasLoadSettled: canvasLoadSettledRef.current,
        canUndo: ornateViewer.current.history?.canUndo === true,
        ruleLoadComplete: blueprintService?.isRuleLoadComplete?.(externalId) === true,
      });
      if (!guard.ok) {
        if (guard.kind === "empty") return blocked(loadingReason());
        if (guard.kind === "incomplete-count") {
          log.warn("Skipping save: canvas export looks incomplete (flat shape count)", {
            exportFlatCount: guard.exportFlatCount,
            shapeBaseline: guard.shapeBaseline,
            removedOnPurpose: guard.removedOnPurpose,
          });
          return blocked(loadingReason());
        }
        if (guard.kind === "ts-dropped") {
          log.warn("Skipping save: canvas export dropped time-series shapes", {
            priorTsCount: guard.priorTsCount,
            exportTsCount: guard.exportTsCount,
          });
          return blocked("Getting time series ready");
        }
        log.warn(
          "Skipping save: rule groups have zero rules while shapes still reference them (likely 429 partial DMS load)"
        );
        return blocked("Getting rules ready");
      }
      const mergedOrnateShapes = mergeSuppressedDiagramAnnotationIdsIntoExport(
        exportedShapes,
        base.ornateShapes
      );
      const cleaned = sanitizeShapesForSave(mergedOrnateShapes);
      if (cleaned.fixes > 0) {
        log.warn(`Cleaned ${cleaned.fixes} value(s) that can't be saved (functions, NaN)`);
      }
      // Shapes DMS refused last time are left out until they change, so one bad shape doesn't
      // cost a round of rejected requests on every save.
      const rejected = rejectedShapesRef.current;
      const heldBack: UnsavedShape[] = [];
      const toSave = rejected.size
        ? cleaned.shapes.filter((shape) => {
            const id = String(shape.attrs?.id ?? "");
            const prior = rejected.get(id);
            if (!prior) return true;
            let json = "";
            try {
              json = JSON.stringify(shape);
            } catch {
              return true;
            }
            if (json !== prior.json) {
              rejected.delete(id);
              return true;
            }
            heldBack.push({
              id,
              type: String(shape.attrs?.type ?? shape.className ?? "Shape"),
              reason: "DMS rejected this shape's data",
            });
            return false;
          })
        : cleaned.shapes;
      const partition = partitionSaveableShapes(toSave);
      const failedExport: UnsavedShape[] = exportFailedIds.map((id) => ({
        id,
        type: "Shape",
        reason: "Shape data couldn't be read",
      }));
      const leftOut = [...failedExport, ...partition.unsaved, ...heldBack];
      leftOutOfSaveIdsRef.current = new Set(leftOut.map((s) => s.id).filter(Boolean));
      blueprintService?.setShapesToKeepOnSave?.(
        externalId,
        leftOut.map((s) => s.id).filter(Boolean)
      );
      const next: BlueprintDefinition = {
        ...base,
        externalId,
        ornateShapes: partition.shapes,
        defaultStyleAttributesByOrnateShapeId:
          ornateViewer.current.defaultStyleAttributesByOrnateShapeId,
      };
      // Guards passed — clear any prior block reason before starting the save write
      saveBlockReasonRef.current = undefined;
      setSaveBlockReason(undefined);
      const startSeq = changeSeqRef.current;
      // A refresh from here on must not lose this payload: keep it locally until DMS confirms.
      pendingDraftRef.current?.onSaveStarted(
        {
          definition: next,
          keepServerIds: leftOut.map((s) => s.id).filter(Boolean),
          ruleGraphTrusted: blueprintService?.isRuleLoadComplete?.(externalId) === true,
        },
        startSeq
      );
      try {
        const result = await saveBlueprintMutation.mutateAsync(next);
        const rejectedNow: UnsavedShape[] = [];
        for (const r of result?.rejectedShapes ?? []) {
          const shape = partition.shapes.find((s) => String(s.attrs?.id) === r.ornateShapeId);
          if (shape) {
            rejected.set(r.ornateShapeId, {
              json: JSON.stringify(shape),
              message: r.message,
            });
          }
          rejectedNow.push({
            id: r.ornateShapeId,
            type: String(shape?.attrs?.type ?? shape?.className ?? "Shape"),
            reason: "DMS rejected this shape's data",
          });
        }
        setUnsavedShapes([...leftOut, ...rejectedNow]);
        // DMS holds `next` now (minus what it left out): the new base for the local draft.
        pendingDraftRef.current?.onSaveConfirmed(
          next,
          [...leftOut, ...rejectedNow].map((s) => s.id).filter(Boolean),
          startSeq
        );
        saveBlockReasonRef.current = undefined;
        setSaveBlockReason(undefined);
        setSaveFailure(null);
        saveRefusalsRef.current = 0;
        window.clearTimeout(saveRetryTimerRef.current);
        evalBlockedSinceRef.current = null;
        // Edits made while this save ran still need saving.
        if (changeSeqRef.current !== startSeq) markDirty(true);
        return true;
      } catch (error) {
        if (isBlueprintArchivedSaveError(error)) {
          window.clearTimeout(saveRetryTimerRef.current);
          saveBlockReasonRef.current = undefined;
          setSaveBlockReason(undefined);
          setSaveFailure(null);
          setArchivedSave({ message: error.message, removedForGood: error.removedForGood });
          return false;
        }
        let refusedForGood = false;
        if (isBlueprintSaveSkippedError(error)) {
          // Refused because the canvas looks incomplete. While pages or annotations are still
          // loading that is expected; once nothing is loading, repeated refusals are a failure.
          const stillLoading =
            pdfRendersPendingRef.current > 0 || annotationLoadsPendingRef.current > 0;
          if (stillLoading) {
            saveRefusalsRef.current = 0;
            return blocked(loadingReason());
          }
          saveRefusalsRef.current += 1;
          if (saveRefusalsRef.current < SAVE_REFUSALS_BEFORE_FAILURE) {
            return blocked(loadingReason());
          }
          log.warn("Save keeps being refused with nothing loading", {
            refusals: saveRefusalsRef.current,
            reason: error.reason,
          });
          refusedForGood = true;
        }
        const kind = refusedForGood ? "other" : classifySaveError(error);
        const attempts = refusedForGood
          ? Math.max(SAVE_FAILURES_BEFORE_NOTICE, (saveFailureRef.current?.attempts ?? 0) + 1)
          : (saveFailureRef.current?.attempts ?? 0) + 1;
        log.error("Save failed", { kind, attempts, error });
        if (refusedForGood) {
          saveBlockReasonRef.current = undefined;
          setSaveBlockReason(undefined);
        }
        window.clearTimeout(saveRetryTimerRef.current);
        let retryAt: number | undefined;
        if (kind !== "forbidden") {
          const delay = saveRetryDelayMs(attempts - 1);
          retryAt = Date.now() + delay;
          saveRetryTimerRef.current = window.setTimeout(() => {
            if (isDirtyRef.current) void onSaveRef.current();
          }, delay);
        }
        setSaveFailure({
          kind,
          message: refusedForGood ? SAVE_REFUSED_MESSAGE : describeSaveError(error),
          attempts,
          retryAt,
        });
        return false;
      }
    },
    [blueprintService, externalId, markDirty, ruleLibraryImportLock, saveBlueprintMutation]
  );

  onSaveRef.current = onSave;

  // "Last edited" moves only for saves that carry a user change. The service remembers the mark
  // until a save that writes it completes, so coalesced or retried saves still count.
  const markUserEditRef = useRef<() => void>(() => {});
  markUserEditRef.current = () => {
    const id = blueprintForSaveRef.current?.externalId ?? externalId;
    if (id) blueprintService?.markUserEdit?.(id);
    pendingDraftRef.current?.noteUserEdit();
  };

  const savePendingRef = useRef(false);
  useEffect(() => {
    savePendingRef.current = saveBlueprintMutation.isPending;
  }, [saveBlueprintMutation.isPending]);

  const waitForSaveIdle = useCallback((): Promise<void> => {
    if (!savePendingRef.current) return Promise.resolve();
    return new Promise((resolve) => {
      const intervalId = window.setInterval(() => {
        if (!savePendingRef.current) {
          window.clearInterval(intervalId);
          resolve();
        }
      }, 50);
    });
  }, []);

  const canWriteBlueprint =
    canEditAppRole &&
    !!blueprintReference &&
    blueprintService?.getAccessRights(blueprintReference) === "WRITE";
  canWriteBlueprintRef.current = canWriteBlueprint;

  // Local copy of the changes DMS has not confirmed yet, so a refresh cannot lose them.
  const draftScope = useMemo(() => buildDraftScope(client, user), [client, user]);
  /** Exports the canvas like a save would (same completeness guards); undefined while loading. */
  const captureDraft = (): DraftCapture | undefined => {
    const viewer = ornateViewer?.current;
    const latest = blueprintForSaveRef.current;
    if (!viewer || !latest || !externalId || blueprintDeletedRef.current) return undefined;
    const exported = viewer.export();
    const failedIds = viewer.peekExportFailedIds?.() ?? [];
    const base = dropRemovedRuleGroups(withPendingRuleGraphForSave(latest, externalId));
    const ruleLoadComplete = blueprintService?.isRuleLoadComplete?.(externalId) === true;
    const guard = checkExportComplete({
      externalId,
      exportedShapes: exported,
      exportFailedCount: failedIds.length,
      base,
      lastSaved: lastSavedBlueprintRef.current,
      canvasLoadSettled: canvasLoadSettledRef.current,
      canUndo: viewer.history?.canUndo === true,
      ruleLoadComplete,
    });
    if (!guard.ok) return undefined;
    const cleaned = sanitizeShapesForSave(
      mergeSuppressedDiagramAnnotationIdsIntoExport(exported, base.ornateShapes)
    );
    const partition = partitionSaveableShapes(cleaned.shapes);
    // Shapes the draft cannot hold: DMS keeps its version of them when the draft is restored.
    const keepServerIds = new Set<string>(failedIds);
    for (const s of partition.unsaved) if (s.id) keepServerIds.add(s.id);
    for (const id of leftOutOfSaveIdsRef.current) keepServerIds.add(id);
    for (const id of rejectedShapesRef.current.keys()) keepServerIds.add(id);
    return {
      definition: {
        ...base,
        externalId,
        ornateShapes: partition.shapes,
        defaultStyleAttributesByOrnateShapeId: viewer.defaultStyleAttributesByOrnateShapeId,
      },
      keepServerIds: [...keepServerIds],
      ruleGraphTrusted: ruleLoadComplete,
    };
  };
  const pendingDraft = usePendingSaveDraft({
    enabled: canWriteBlueprint,
    externalId,
    scope: draftScope,
    changeSeqRef,
    canvasLoadSettledRef,
    capture: captureDraft,
    triggers: { isDirty, canvasTick, blueprint },
  });
  pendingDraftRef.current = pendingDraft;

  /** The user chose which of their clashing versions to keep: replace the held definition. */
  const onResolveRestoreConflicts = (keepKeys: ReadonlySet<string>) => {
    const restoring = restoreInfoRef.current;
    if (!restoring || !externalId) return;
    const resolved = resolveRestore(restoring, keepKeys);
    queryClient.setQueryData<FetchedBlueprintDefinition>(
      getFetchBlueprintDefinitionQueryKey(externalId),
      (old) =>
        old
          ? {
              ...old,
              definition: resolved,
              restore: { ...restoring, conflicts: [] },
            }
          : old
    );
  };

  // Drafts that were left alone on purpose are explained once, not silently ignored.
  const draftNotice = data?.draftNotice;
  useEffect(() => {
    if (!draftNotice) return;
    showToast({
      title:
        draftNotice === "blueprint-missing"
          ? "This blueprint no longer exists. Unsaved changes from an earlier session were not restored."
          : "You no longer have edit access. Unsaved changes from an earlier session were not restored.",
      variant: "warning",
      dedupeKey: `blueprint-draft-notice-${draftNotice}`,
    });
  }, [draftNotice, showToast]);

  const blueprintUpdates = useBlueprintUpdates({
    blueprintId: externalId,
    canEdit: canWriteBlueprint,
    ready:
      hasCompletedInitialLoad && !annotationsPending && !pdfRendersPending && !isDoLoadInProgress,
    ornate: ornateViewer?.current,
    blueprintRef: blueprintForSaveRef,
    shapeRuleGroupsRef,
    showToast,
    hideToast,
    onShowUpdates: () => setIsBlueprintSidebarOpen(true),
    onShapesRemoved: (keys) =>
      setCommentPanelTarget((prev) =>
        prev.kind === "shape" && keys.has(prev.shapeId) ? { kind: "closed" } : prev
      ),
  });

  useBlueprintAgentServer({
    blueprintExternalId: stableBlueprintExternalId,
    ready: hasCompletedInitialLoad && !annotationsPending && !isDoLoadInProgress,
    summaryKey: agentSummaryKey(blueprintDefinition),
    ornateViewer,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel: getThreadResourceLabel,
    requestSaveReport: setAtlasSaveReport,
  });

  const preparingDuplicateRef = useRef(false);
  const runBlueprintAction = async (id: BlueprintActionId) => {
    if (!blueprintReference) return;
    if (id === "download") {
      try {
        await ornateViewer?.current?.download(blueprint?.name || "untitled-blueprint");
        showToast({ title: "Download started", variant: "success" });
      } catch {
        showToast({ title: "Download failed", variant: "error" });
      }
    } else if (id === "share") {
      setSharingBlueprint(blueprintReference);
    } else if (id === "rename") {
      startRenameRef.current?.();
    } else if (id === "duplicate") {
      if (preparingDuplicateRef.current) return;
      preparingDuplicateRef.current = true;
      try {
        // The copy is made from what is saved, so unsaved edits go in first.
        await waitForSaveIdle();
        if (isDirtyRef.current) await onSave(undefined, { skipEvalWait: true });
        if (isDirtyRef.current) {
          showToast({
            title: "Couldn't duplicate the blueprint",
            message: `Your latest changes aren't saved yet. ${
              saveFailureRef.current?.message ?? saveBlockReasonRef.current ?? "Try again shortly."
            }`,
            variant: "error",
          });
          return;
        }
        setDuplicatingBlueprint({
          ...blueprintReference,
          name: blueprint?.name ?? blueprintReference.name,
        });
      } finally {
        preparingDuplicateRef.current = false;
      }
    } else if (id === "delete") {
      setDeleteConfirmOpen(true);
    }
  };

  const confirmDeleteBlueprint = () => {
    if (!blueprintReference) return;
    // Set first: a save landing during the delete would bring the blueprint back.
    blueprintDeletedRef.current = true;
    window.clearTimeout(saveRetryTimerRef.current);
    setDeleteConfirmOpen(false);
    deleteBlueprintMutation.mutate(blueprintReference.externalId);
    navigate("home");
  };

  // Autosave shortly after the last change; while a save is blocked (loading, evaluating), keep
  // checking every couple of seconds. Failed saves retry on their own timer (see onSave).
  useEffect(() => {
    if (!canWriteBlueprint || !isDirty || archivedSave) return;
    const timer = window.setTimeout(
      () => {
        if (isDirtyRef.current && !savePendingRef.current && !saveFailureRef.current) {
          void onSave();
        }
      },
      saveBlockReason ? 2_000 : 3_000
    );
    return () => window.clearTimeout(timer);
  }, [
    canWriteBlueprint,
    isDirty,
    archivedSave,
    canvasTick,
    blueprint,
    saveBlockReason,
    saveBlockTick,
    onSave,
  ]);

  // Coming back online: retry a failed save straight away.
  const [isOffline, setIsOffline] = useState(() => navigator.onLine === false);
  useEffect(() => {
    if (!canWriteBlueprint) return;
    const onOnline = () => {
      setIsOffline(false);
      if (!saveFailureRef.current || !isDirtyRef.current) return;
      window.clearTimeout(saveRetryTimerRef.current);
      void onSaveRef.current();
    };
    const onOffline = () => setIsOffline(true);
    window.addEventListener("online", onOnline);
    window.addEventListener("offline", onOffline);
    return () => {
      window.removeEventListener("online", onOnline);
      window.removeEventListener("offline", onOffline);
    };
  }, [canWriteBlueprint]);

  // Explicit Save shortcut (Cmd+S / Ctrl+S)
  useEffect(() => {
    if (!canWriteBlueprint) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
        e.preventDefault();
        if (!saveBlueprintMutation.isPending && ruleLibraryImportLock === 0) {
          void onSaveRef.current(undefined, { skipEvalWait: true });
        }
      }
    };
    window.addEventListener("keydown", onKeyDown, true);
    return () => window.removeEventListener("keydown", onKeyDown, true);
  }, [canWriteBlueprint, ruleLibraryImportLock, saveBlueprintMutation.isPending]);

  useEffect(() => {
    return () => {
      activeAnnotationChunkCancelsRef.current.forEach((cancel) => cancel());
      activeAnnotationChunkCancelsRef.current.clear();
      window.clearTimeout(saveRetryTimerRef.current);
    };
  }, []);

  // Debug switch on: log main-thread tasks over 200 ms.
  useEffect(() => watchLongTasks(), []);

  // Auto-save interval: runs every 30 seconds
  useEffect(() => {
    // Skip auto-save if user lacks app-level edit permission or blueprint-level WRITE access
    if (
      !canEditAppRole ||
      !blueprintReference ||
      blueprintService?.getAccessRights(blueprintReference) !== "WRITE"
    )
      return;
    const interval = setInterval(() => {
      if (isDirtyRef.current && !savePendingRef.current && !ruleEvaluationInProgressRef.current) {
        onSave();
      }
    }, 30_000);
    return () => clearInterval(interval);
  }, [canEditAppRole, blueprintReference, blueprintService, onSave]);

  // Save-on-blur: flush unsaved edits before the tab goes to background.
  // Browsers throttle setInterval for backgrounded tabs so the 30s auto-save
  // may not fire. This ensures dirty state is persisted before React Query's
  // staleTime elapses, preventing the dirty-guard in the load effect from
  // permanently blocking the next refetch-after-save.
  useEffect(() => {
    if (
      !canEditAppRole ||
      !blueprintReference ||
      blueprintService?.getAccessRights(blueprintReference) !== "WRITE"
    )
      return;
    const handler = () => {
      if (isDirtyRef.current && !savePendingRef.current && !ruleEvaluationInProgressRef.current) {
        onSave();
      }
    };
    const visibilityHandler = () => {
      if (document.visibilityState === "hidden") handler();
    };
    window.addEventListener("blur", handler);
    document.addEventListener("visibilitychange", visibilityHandler);
    return () => {
      window.removeEventListener("blur", handler);
      document.removeEventListener("visibilitychange", visibilityHandler);
    };
  }, [canEditAppRole, blueprintReference, blueprintService, onSave]);

  useEffect(() => {
    if (
      !canEditAppRole ||
      !blueprintReference ||
      blueprintService?.getAccessRights(blueprintReference) !== "WRITE"
    )
      return;
    const handler = (event: BeforeUnloadEvent) => {
      if (isDirtyRef.current || savePendingRef.current) {
        // Everything DMS has not confirmed is already stored locally and comes back after the
        // reload: nothing to warn about.
        if (pendingDraftRef.current?.isStoredUpToDate()) return;
        event.preventDefault();
        event.returnValue = "";
      }
    };
    window.addEventListener("beforeunload", handler);
    return () => window.removeEventListener("beforeunload", handler);
  }, [canEditAppRole, blueprintReference, blueprintService]);

  const [navigationSaveInProgress, setNavigationSaveInProgress] = useState(false);
  /** Open while leaving with changes that could not be saved; resolves with the user's choice. */
  const [leaveDialog, setLeaveDialog] = useState<{
    reason: string;
    unsaved: UnsavedShape[];
    /** False when saving cannot work any more (the blueprint was deleted). */
    canRetry: boolean;
    resolve: (choice: "stay" | "retry" | "leave") => void;
  } | null>(null);

  // Tell the user once a save keeps failing (or can't succeed at all), not on every attempt.
  useEffect(() => {
    if (!saveFailure) return;
    if (saveFailure.kind === "forbidden" || saveFailure.attempts === SAVE_FAILURES_BEFORE_NOTICE) {
      showToast({
        title:
          saveFailure.kind === "forbidden" ? "Changes can't be saved" : "Changes not saved yet",
        message: saveFailure.message,
        variant: saveFailure.kind === "forbidden" ? "error" : "warning",
        dedupeKey: "blueprint-save-failure",
        action:
          saveFailure.kind === "forbidden"
            ? undefined
            : {
                label: "Retry",
                onClick: () => {
                  window.clearTimeout(saveRetryTimerRef.current);
                  void onSaveRef.current();
                },
              },
      });
    }
  }, [saveFailure, showToast]);

  const focusUnsavedShape = (shapeId: string) => focusShapeOnCanvas(shapeId);
  const deleteUnsavedShape = (shapeId: string) => {
    const node = ornateViewer?.current?.getNodeById(shapeId, { silent: true });
    if (node) deleteCanvasShapes([node]);
    setUnsavedShapes((prev) => prev.filter((s) => s.id !== shapeId));
    rejectedShapesRef.current.delete(shapeId);
  };

  // Outline shapes that were left out of the last save. Overlay only: never exported or selectable.
  useEffect(() => {
    const viewer = ornateViewer?.current;
    const top = viewer?.layers?.top;
    if (!viewer || !top || unsavedShapes.length === 0) return;
    const drawn: Konva.Node[] = [];
    for (const shape of unsavedShapes) {
      const node = viewer.getNodeById(shape.id, { silent: true });
      if (!node) continue;
      const r = node.getClientRect({ relativeTo: viewer.layers.main });
      const scale = viewer.stage.scaleX() || 1;
      const outline = new Konva.Rect({
        x: r.x - 4 / scale,
        y: r.y - 4 / scale,
        width: r.width + 8 / scale,
        height: r.height + 8 / scale,
        stroke: "#dc2626",
        strokeWidth: 2 / scale,
        dash: [6 / scale, 4 / scale],
        listening: false,
        preventSerialize: true,
        name: "unsaved-shape-outline",
      });
      const badge = new Konva.Circle({
        x: r.x + r.width + 4 / scale,
        y: r.y - 4 / scale,
        radius: 7 / scale,
        fill: "#dc2626",
        listening: false,
        preventSerialize: true,
        name: "unsaved-shape-outline",
      });
      top.add(outline, badge);
      drawn.push(outline, badge);
    }
    top.batchDraw();
    return () => {
      for (const n of drawn) n.destroy();
      top.batchDraw();
    };
  }, [unsavedShapes, canvasTick, ornateViewer]);

  const unsavedShapeCount = unsavedShapes.length;
  const lastUnsavedNoticeRef = useRef(0);
  useEffect(() => {
    if (unsavedShapeCount === 0 || unsavedShapeCount === lastUnsavedNoticeRef.current) {
      lastUnsavedNoticeRef.current = unsavedShapeCount;
      return;
    }
    lastUnsavedNoticeRef.current = unsavedShapeCount;
    const first = unsavedShapesRef.current[0];
    showToast({
      title:
        unsavedShapeCount === 1
          ? "1 shape couldn't be saved"
          : `${unsavedShapeCount} shapes couldn't be saved`,
      variant: "warning",
      dedupeKey: "blueprint-unsaved-shapes",
      action: first ? { label: "Show", onClick: () => focusUnsavedShape(first.id) } : undefined,
    });
  }, [unsavedShapeCount, showToast]);

  useEffect(() => {
    if (!canWriteBlueprint) {
      setNavigationGuard(null);
      return;
    }
    const sleep = (ms: number) => new Promise((r) => window.setTimeout(r, ms));
    const LEAVE_WAIT_MS = 30_000;
    const guard = async (): Promise<boolean> => {
      if (blueprintDeletedRef.current) return true;
      setNavigationSaveInProgress(true);
      try {
        if (savePendingRef.current) await waitForSaveIdle();
        if (isDirtyRef.current) {
          const deadline = Date.now() + LEAVE_WAIT_MS;
          let saved = await onSave(undefined, { skipEvalWait: true });
          // Only wait while the save is held up by something that finishes on its own.
          while (
            !saved &&
            isDirtyRef.current &&
            saveBlockReasonRef.current &&
            saveBlockReasonRef.current !== NO_EDIT_ACCESS_REASON &&
            !saveFailureRef.current &&
            Date.now() < deadline
          ) {
            await sleep(1_000);
            if (savePendingRef.current) await waitForSaveIdle();
            saved = await onSave(undefined, { skipEvalWait: true });
          }
        }
      } finally {
        setNavigationSaveInProgress(false);
      }
      const unsaved = unsavedShapesRef.current;
      if (!isDirtyRef.current && unsaved.length === 0) return true;
      const archived = archivedSaveRef.current;
      const reason = isDirtyRef.current
        ? (archived?.message ??
          saveFailureRef.current?.message ??
          saveBlockReasonRef.current ??
          "Save failed")
        : unsaved.length === 1
          ? "1 shape couldn't be saved"
          : `${unsaved.length} shapes couldn't be saved`;
      const choice = await new Promise<"stay" | "retry" | "leave">((resolve) =>
        setLeaveDialog({ reason, unsaved, canRetry: !archived, resolve })
      );
      setLeaveDialog(null);
      if (choice === "leave") {
        // The user chose to drop the unsaved changes: they must not come back on the next visit.
        void pendingDraftRef.current?.discard();
        return true;
      }
      if (choice === "retry") {
        saveFailureRef.current = null;
        setSaveFailure(null);
        window.clearTimeout(saveRetryTimerRef.current);
        return guard();
      }
      return false;
    };
    setNavigationGuard(guard);
    return () => setNavigationGuard(null);
  }, [canWriteBlueprint, setNavigationGuard, onSave, waitForSaveIdle]);

  const onTimeSeriesShapeAdded = useCallback(
    (payload: {
      timeseriesExternalId: string;
      shapeId: string;
      parentAssetShapeId?: string;
    }) => {
      const { timeseriesExternalId, shapeId } = payload;
      if (!timeseriesExternalId?.trim() || !shapeId) return;
      // The new shape gets the groups whose scope covers its series, like every linked shape.
      ruleScopeRefreshRef.current();
    },
    []
  );

  const handleAddFileResult = useCallback(
    (result: { success: boolean; error?: string }) => {
      if (result.success) {
        return;
      }
      if (result.error === PAGE_LIMIT_EXCEEDED_ERROR) {
        setBackgroundFileLimitModalOpen(true);
        return;
      }
      showToast({
        title: "Failed to add file",
        message: result.error || "Failed to add file to blueprint",
        variant: "error",
      });
    },
    [showToast]
  );

  const handleAddFile = useCallback(
    async (file: FileInfo, options?: { zoomOnLoad?: boolean }): Promise<AddFileResult> => {
      if (!canWriteBlueprint) {
        const result = { success: false, error: NO_EDIT_ACCESS_REASON };
        handleAddFileResult(result);
        return result;
      }
      const result = options ? await addFile(file, options) : await addFile(file);
      handleAddFileResult(result);
      return result;
    },
    [canWriteBlueprint, addFile, handleAddFileResult]
  );

  const blueprintForAccess = blueprint ?? blueprintDefinition;
  // User must have both app-level edit permission AND blueprint-level WRITE access
  const editAccess = useEditAccess(blueprintForAccess);
  useEditAccessDebugLog(editAccess);
  const hasEditAccess = editAccess.canEdit;
  ruleScopeRefreshRef.current = useRuleScopeMaintenance({
    ornateViewer,
    blueprint,
    setBlueprint,
    enabled: hasEditAccess,
  });
  // Until the service and the blueprint are known, "can't edit" is not yet "view only".
  const viewOnlyReason = blueprintForAccess && blueprintService ? editAccess.reason : undefined;

  const topBarTitle =
    blueprint?.externalId === externalId ? blueprint.name : (blueprintReference?.name ?? undefined);

  return (
    <PageWrapper
      onKeyDown={(e) => {
        e.stopPropagation();
      }}
    >
      <TopBarComponent
        key={`topbar-${externalId}`}
        title={topBarTitle}
        isEditable={hasEditAccess}
        viewOnlyReason={viewOnlyReason}
        lastSavedAt={lastSavedAt}
        trailingActions={<OpenAtlasButton />}
        isExplicitSavePending={explicitSaveInProgress}
        saveStatus={
          !canWriteBlueprint
            ? undefined
            : archivedSave
              ? {
                  saving: false,
                  reason: archivedSave.message,
                  failed: true,
                  retryable: false,
                  onRetry: () => {},
                  unsavedShapes,
                  onShowShape: focusUnsavedShape,
                  onDeleteShape: deleteUnsavedShape,
                }
              : {
                  saving:
                    saveBlueprintMutation.isPending ||
                    (isDirty && (!saveFailure || saveFailure.kind === "transient")),
                  writing: saveBlueprintMutation.isPending,
                  reason: isOffline
                    ? "You're offline. Changes save when you're back online"
                    : saveFailure
                      ? saveFailure.kind === "transient"
                        ? `${saveFailure.message}, retrying soon`
                        : saveFailure.message
                      : saveBlockReason,
                  offline: isOffline,
                  failed:
                    !!saveFailure &&
                    (saveFailure.kind !== "transient" ||
                      saveFailure.attempts >= SAVE_FAILURES_BEFORE_NOTICE),
                  onRetry: () => {
                    window.clearTimeout(saveRetryTimerRef.current);
                    saveFailureRef.current = null;
                    setSaveFailure(null);
                    void onSaveRef.current(undefined, { skipEvalWait: true });
                  },
                  unsavedShapes,
                  onShowShape: focusUnsavedShape,
                  onDeleteShape: deleteUnsavedShape,
                }
        }
        startRenameRef={startRenameRef}
        onTitleChange={(nextTitle) => {
          if (!blueprint || blueprint.name === nextTitle) return;
          const nextBlueprint = {
            ...blueprint,
            name: nextTitle,
          };

          setBlueprint(nextBlueprint);
          markUserEditRef.current();
          void onSave(nextBlueprint, { skipEvalWait: true });
        }}
        actions={
          <div className="flex items-center gap-1.5">
            <Tooltip content="Comments">
              <Button
                type="ghost"
                aria-label="Open comments"
                onClick={() => setCommentPanelTarget({ kind: "hub" })}
                className="relative"
              >
                <IconMessageCircle className="size-4" aria-hidden />
                {openCommentRootCount > 0 && (
                  <span className="absolute right-1 top-1 flex h-3.5 min-w-3.5 items-center justify-center rounded-[7px] bg-emerald-600 px-[3px] text-[9px] font-bold leading-none text-white">
                    {openCommentRootCount > 99 ? "99+" : openCommentRootCount}
                  </span>
                )}
              </Button>
            </Tooltip>
            {blueprintAgentId && (
              <Tooltip content="Reports">
                <Button
                  type="ghost"
                  aria-label="Open reports"
                  onClick={() => setIsReportsModalOpen(true)}
                >
                  <IconChartBar className="size-4" aria-hidden />
                </Button>
              </Tooltip>
            )}
            <BlueprintActions
              availability={getBlueprintActionAvailability(blueprintReference, blueprintService, {
                canEdit: canEditAppRole,
                canAdminister,
                place: "blueprint",
              })}
              onAction={(id) => void runBlueprintAction(id)}
            />
          </div>
        }
        saveButton={
          blueprintReference && hasEditAccess ? (
            <DisabledReasonTooltip
              reason={
                saveBlueprintMutation.isPending
                  ? "Saving…"
                  : ruleLibraryImportLock > 0
                    ? "Loading…"
                    : undefined
              }
            >
              <Button
                icon="Save"
                type="primary"
                onClick={() => onSave(undefined, { skipEvalWait: true })}
                disabled={saveBlueprintMutation.isPending || ruleLibraryImportLock > 0}
              >
                Save
              </Button>
            </DisabledReasonTooltip>
          ) : null
        }
      />
      {archivedSave && (
        <RecentlyDeletedSaveNotice
          blueprint={blueprintReference}
          removedForGood={archivedSave.removedForGood}
          message={archivedSave.message}
          onRestored={() => {
            setArchivedSave(null);
            markDirty(true);
          }}
        />
      )}
      {(showBlueprintLoadOverlay || navigationSaveInProgress) && (
        <BlueprintLoadingOverlay
          variant={navigationSaveInProgress ? "saving" : "loading"}
          saveStage={saveBlueprintMutation.isPending ? "writing" : "waiting"}
          statusText={saveBlockReason}
          phase={loadOverlayPhase}
          loadActiveStepIndex={loadOverlayActiveStep}
          blueprintName={blueprintDefinition?.name}
          waitingForChoice={awaitingRestoreChoice}
        />
      )}

      {/* Above the overlay (layer "blocking"): the load waits for this answer. */}
      <RestoreConflictsModal
        conflicts={restoreInfo?.conflicts ?? []}
        onResolve={onResolveRestoreConflicts}
      />

      <Modal
        visible={leaveDialog !== null}
        onCancel={() => leaveDialog?.resolve("stay")}
        title="Your latest changes aren't saved"
        width={440}
        // Above the page overlays: it can open while the load overlay is still up.
        layer="blocking"
        footer={[
          <Button
            key="leave"
            type="ghost-destructive"
            onClick={() => leaveDialog?.resolve("leave")}
          >
            Leave without saving
          </Button>,
          ...(leaveDialog?.canRetry === false
            ? []
            : [
                <Button key="retry" type="secondary" onClick={() => leaveDialog?.resolve("retry")}>
                  Retry now
                </Button>,
              ]),
          <Button key="stay" type="primary" onClick={() => leaveDialog?.resolve("stay")}>
            Stay
          </Button>,
        ]}
      >
        <p className="m-0 text-sm text-muted-foreground">{leaveDialog?.reason}</p>
        {leaveDialog && leaveDialog.unsaved.length > 0 ? (
          <ul className="m-0 mt-3 list-disc pl-5 text-sm text-muted-foreground">
            {leaveDialog.unsaved.slice(0, 5).map((s) => (
              <li key={s.id}>
                {s.name ? `${s.type} "${s.name}"` : s.type}: {s.reason}
              </li>
            ))}
            {leaveDialog.unsaved.length > 5 ? (
              <li>and {leaveDialog.unsaved.length - 5} more</li>
            ) : null}
          </ul>
        ) : null}
      </Modal>

      {isAccessError && (
        <FullScreenOverlay>
          <StatusMessage
            type="Error"
            message="You don't have permission to view this blueprint. It may be private or you may need to request access from the owner."
          />
          <div style={{ marginTop: "24px", textAlign: "center" }}>
            <Button
              type="primary"
              onClick={() => {
                navigate("home");
              }}
            >
              Go to Home
            </Button>
          </div>
        </FullScreenOverlay>
      )}

      {queryError && !isAccessError && (
        <FullScreenOverlay>
          <StatusMessage type="Error" message={`Error loading blueprint: ${queryError.message}`} />
          <div style={{ marginTop: "24px", textAlign: "center" }}>
            <Button type="primary" onClick={() => refetch()}>
              Retry
            </Button>
            <Button
              type="ghost"
              onClick={() => {
                navigate("home");
              }}
              style={{ marginLeft: "12px" }}
            >
              Go to Home
            </Button>
          </div>
        </FullScreenOverlay>
      )}

      <PopulateTimeSeriesModal
        isOpen={isPopulateTimeSeriesOpen}
        assetShapes={canvasAssetShapes}
        existingTsExternalIds={canvasTsExternalIds}
        canvasTsTags={canvasTsTags}
        ruleTags={blueprintRuleTags}
        blueprintExternalId={externalId ?? ""}
        listGlobalGroups={(bp, linked) =>
          blueprintService?.listGlobalImportableRuleGroups(bp, linked) ?? Promise.resolve([])
        }
        listGlobalBundles={() =>
          blueprintService?.listGlobalImportableRuleBundlesWithGroupIds("", []) ??
          Promise.resolve([])
        }
        onClose={() => setIsPopulateTimeSeriesOpen(false)}
        onConfirm={({ selections, ruleGroups, saveToLibrary }) => {
          if (!hasEditAccess) return;

          const handle = blueprintHandleRef.current;

          // Everything this import adds (shapes + rule groups) is one undo step.
          const history = ornateViewer?.current?.history;
          history?.beginBatch(HISTORY_LABELS.addTimeSeries);

          const tsExternalIdToNewShapeId = new Map<string, string>();
          let lastAddedShapeId: string | null = null;
          const addedShapeIds: string[] = [];
          let lastAddedParentShapeId: string | undefined;
          let addedTimeSeriesCount = 0;
          try {
            if (handle) {
              const source = liveShapesOr(blueprint?.ornateShapes);
              const alreadyOnCanvas = collectCanvasTsChipExternalIds(source);
              const alreadyOnCanvasTags = collectCanvasTsTags(source);

              for (const sel of selections) {
                const tsExt = String(sel.timeseries.externalId ?? "").trim();
                const tag = timeSeriesTag(sel.timeseries);
                const alreadyAdded =
                  (tsExt && alreadyOnCanvas.has(tsExt)) || (tag && alreadyOnCanvasTags.has(tag));

                if (alreadyAdded) {
                  const existingShapeId = ornateViewer?.current?.stage
                    ?.find(".drawing")
                    .find((n) => {
                      if (!isTimeSeriesChip(n.attrs)) return false;
                      const ext = String(n.attrs?.coreTimeseriesExternalId ?? "").trim();
                      const name = String(n.attrs?.coreTimeseriesName ?? "").trim();
                      return (tsExt && ext === tsExt) || (tag && name === tag);
                    })
                    ?.id();
                  if (existingShapeId) {
                    const shapeId = String(existingShapeId);
                    tsExternalIdToNewShapeId.set(tsExt, shapeId);
                    if (tag) tsExternalIdToNewShapeId.set(tag, shapeId);
                  }
                  continue;
                }

                const parentShapeId =
                  sel.shapeId === UNLINKED_POPULATE_SHAPE_ID ? undefined : sel.shapeId;
                const newShapeId = handle.addTimeSeriesToCanvas(sel.timeseries, parentShapeId);
                if (newShapeId) {
                  addedTimeSeriesCount += 1;
                  tsExternalIdToNewShapeId.set(tsExt, newShapeId);
                  if (tag) tsExternalIdToNewShapeId.set(tag, newShapeId);
                  if (tsExt) alreadyOnCanvas.add(tsExt);
                  if (tag) alreadyOnCanvasTags.add(tag);
                  lastAddedShapeId = newShapeId;
                  addedShapeIds.push(newShapeId);
                  lastAddedParentShapeId = parentShapeId;
                }
              }

              if (lastAddedShapeId && ornateViewer?.current) {
                const viewer = ornateViewer.current;
                if (lastAddedParentShapeId && addedShapeIds.length > 1) {
                  frameShapesInView(viewer, addedShapeIds);
                } else if (lastAddedParentShapeId) {
                  const scale = viewer.stage.scaleX();
                  viewer.zoomToID(lastAddedShapeId, { scale });
                }
                // A bulk insert selects everything it added (no card opens for a multi-selection).
                const addedNodes = addedShapeIds
                  .map((id) => ornateViewer.current?.getNodeById(id, { silent: true }))
                  .filter((n): n is NonNullable<typeof n> => n != null);
                if (addedNodes.length > 0) {
                  ornateViewer.current.transformer.setSelectedNodes(addedNodes as never);
                }
              }
            }
          } catch (error) {
            history?.endBatch();
            throw error;
          }
          const announceAddedTimeSeries = (recorded: boolean) => {
            if (addedTimeSeriesCount > 0)
              showAddedToast(`Added ${addedTimeSeriesCount} time series`, recorded);
          };

          // Build shapeAssignments mapping the new TS shape IDs → group IDs.
          // New groups' tags[] contain the ts externalId(s) they cover; also include any
          // *existing* blueprint groups that were created earlier (e.g. from the library) for those series.
          const tsShapeAssignments: Record<string, string[]> = {};
          for (const group of ruleGroups) {
            for (const tag of group.tags ?? []) {
              const tsShapeId = tsExternalIdToNewShapeId.get(tag);
              if (tsShapeId) {
                tsShapeAssignments[tsShapeId] = [
                  ...(tsShapeAssignments[tsShapeId] ?? []),
                  group.id,
                ];
              }
            }
          }
          if (blueprint) {
            for (const [tsExt, shapeId] of tsExternalIdToNewShapeId) {
              for (const g of blueprint.ruleGroups ?? []) {
                if (!(g.tags ?? []).includes(tsExt)) continue;
                if (!tsShapeAssignments[shapeId]) tsShapeAssignments[shapeId] = [];
                if (!tsShapeAssignments[shapeId].includes(g.id)) {
                  tsShapeAssignments[shapeId] = [...tsShapeAssignments[shapeId], g.id];
                }
              }
            }
          }

          if (ruleGroups.length > 0 || Object.keys(tsShapeAssignments).length > 0) {
            addRuleGroupsFromImport(ruleGroups, tsShapeAssignments, saveToLibrary)
              .then((next) => {
                if (next) onSave(next);
              })
              .catch((error: unknown) => {
                showToast({
                  title: "Couldn't save the rule groups",
                  message: error instanceof Error ? error.message : undefined,
                  variant: "error",
                });
              })
              .finally(() => {
                announceAddedTimeSeries(history?.endBatch() ?? false);
              });
          } else {
            announceAddedTimeSeries(history?.endBatch() ?? false);
          }
        }}
      />

      <PopulateDocumentsModal
        isOpen={isPopulateDocumentsOpen}
        assetShapes={canvasAssetShapes}
        existingFileExternalIds={canvasFileExternalIds}
        onClose={() => setIsPopulateDocumentsOpen(false)}
        onConfirm={async (files) => {
          if (!hasEditAccess) return;
          const history = ornateViewer?.current?.history;
          history?.beginBatch(HISTORY_LABELS.addDocuments);
          let addedDocumentCount = 0;
          let recorded = false;
          try {
            addedDocumentCount = await addDocumentsToBlueprint(
              files,
              handleAddFile,
              ornateViewer?.current
            );
          } finally {
            recorded = history?.endBatch() ?? false;
          }
          if (addedDocumentCount > 0) {
            showAddedToast(
              `Added ${addedDocumentCount} ${addedDocumentCount === 1 ? "document" : "documents"}`,
              recorded
            );
          }
        }}
      />

      <BlueprintShareModal
        visible={sharingBlueprint !== null}
        blueprint={sharingBlueprint}
        ownerEmail={sharingBlueprint?.createdBy?.email}
        isSaving={updateAccessMutation.isPending}
        canManageVisibility={canManageShareVisibility}
        canRemovePeople={canRemoveSharePeople}
        canAddPeople={canAddSharePeople}
        onCancel={() => setSharingBlueprint(null)}
        onBlueprintChange={setSharingBlueprint}
        onSave={(nextBlueprint) => {
          updateAccessMutation.mutate({
            externalId: nextBlueprint.externalId,
            accessRights: nextBlueprint.accessRights,
            accessType: resolveVisibility(nextBlueprint),
          });
        }}
      />

      {duplicatingBlueprint ? (
        <DuplicateBlueprintModal
          source={duplicatingBlueprint}
          ownerEmail={user?.email}
          isDuplicating={false}
          onCancel={() => setDuplicatingBlueprint(null)}
          onDuplicate={(options) => {
            const sourceExternalId = duplicatingBlueprint.externalId;
            setDuplicatingBlueprint(null);
            duplicateBlueprintMutation.mutate({
              sourceExternalId,
              copyExternalId: uuid(),
              ...options,
            });
          }}
        />
      ) : null}

      <DeleteBlueprintModal
        name={deleteConfirmOpen ? blueprint?.name?.trim() || "Untitled Blueprint" : null}
        isDeleting={false}
        onCancel={() => setDeleteConfirmOpen(false)}
        onConfirm={() => confirmDeleteBlueprint()}
      />

      <Modal
        visible={backgroundFileLimitModalOpen}
        onCancel={() => setBackgroundFileLimitModalOpen(false)}
        title="Background file limit reached"
        width={440}
        footer={[
          <Button key="ok" type="primary" onClick={() => setBackgroundFileLimitModalOpen(false)}>
            OK
          </Button>,
        ]}
      >
        <p className="m-0 text-sm text-muted-foreground">
          You&apos;ve reached the limit of {MAX_BACKGROUND_FILES} files. Remove one or more files
          before adding another.
        </p>
      </Modal>

      <RelationCardProvider>
        <BlueprintAgentChatProvider
          key={stableBlueprintExternalId}
          getOpenCommentRootsByShapeId={getOpenCommentRootsByShapeId}
          getCommentResourceLabel={getThreadResourceLabel}
        >
          <RelationCardContent />
          <div
            style={{
              display: "flex",
              flex: 1,
              minHeight: 0,
              position: "relative",
              flexDirection: "row",
            }}
          >
            <div
              style={{
                display: "flex",
                flex: 1,
                minWidth: 0,
                minHeight: 0,
                position: "relative",
                // Collapse ornate tool dock when the data sidebar is hidden.
                ["--blueprint-sidebar-width" as string]: isBlueprintSidebarOpen
                  ? `${blueprintSidebarWidth}px`
                  : "0px",
              }}
            >
              <div
                className={isBlueprintSidebarOpen ? "flex min-h-0 shrink-0" : "hidden"}
                style={{
                  width: isBlueprintSidebarOpen ? blueprintSidebarWidth : 0,
                  minWidth: isBlueprintSidebarOpen ? blueprintSidebarWidth : 0,
                }}
              >
                <Sidebar
                  shapes={shapesInCanvas ?? []}
                  externalId={externalId}
                  onAddFile={handleAddFile}
                  canAddDocuments={Boolean(canWriteBlueprint)}
                  onExistingFileClicked={onExistingFileClicked}
                  onExistingAssetClicked={onExistingAssetClicked}
                  onShapeClicked={onShapeClicked}
                  onOpenPopulateTimeSeries={
                    canWriteBlueprint ? () => setIsPopulateTimeSeriesOpen(true) : undefined
                  }
                  onOpenPopulateDocuments={
                    canWriteBlueprint ? () => setIsPopulateDocumentsOpen(true) : undefined
                  }
                  onOpenAssetCard={() => {}}
                  onOpenTimeSeriesCard={() => {}}
                  onHide={() => setIsBlueprintSidebarOpen(false)}
                  updates={canWriteBlueprint ? blueprintUpdates : undefined}
                  isVisible={isBlueprintSidebarOpen}
                />
                {isBlueprintSidebarOpen ? (
                  <div
                    onMouseDown={(e) => {
                      if (e.button !== 0) return;
                      e.preventDefault();
                      const startX = e.clientX;
                      const startWidth = blueprintSidebarWidth;
                      const handleMove = (moveEvent: MouseEvent) => {
                        const delta = moveEvent.clientX - startX;
                        const newWidth = Math.max(
                          240,
                          Math.min((50 * window.innerWidth) / 100, startWidth + delta)
                        );
                        setBlueprintSidebarWidth(newWidth);
                      };
                      const handleUp = () => {
                        document.removeEventListener("mousemove", handleMove);
                        document.removeEventListener("mouseup", handleUp);
                      };
                      document.addEventListener("mousemove", handleMove);
                      document.addEventListener("mouseup", handleUp);
                    }}
                    style={{
                      width: "4px",
                      cursor: "col-resize",
                      backgroundColor: "#e5e7eb",
                      height: "100%",
                      flex: "0 0 4px",
                    }}
                  />
                ) : null}
              </div>
              {!isBlueprintSidebarOpen ? (
                <div className="relative flex shrink-0 items-start border-r border-gray-200 bg-white pt-1">
                  <Button
                    type="ghost"
                    aria-label="Show sidebar"
                    aria-expanded={false}
                    onClick={() => setIsBlueprintSidebarOpen(true)}
                  >
                    <IconLayoutSidebar className="size-4" aria-hidden />
                    {canWriteBlueprint && blueprintUpdates.newCount > 0 ? (
                      <span
                        role="status"
                        aria-label="New updates from CDF"
                        className="absolute right-1.5 top-2 size-2 rounded-full bg-blue-600"
                      />
                    ) : null}
                  </Button>
                </div>
              ) : null}

              {/* Interactive blueprint & toolbar */}
              <div style={{ flex: 1, minWidth: 0, position: "relative" }}>
                <Blueprint
                  canvas={{
                    blueprint,
                    blueprintRef: blueprintHandleRef,
                    // Post-load hydration (undo, added sheets) must not pause rules and overlays.
                    isCanvasContentReady: isCanvasContentReady || hasCompletedInitialLoad,
                    loadSessionId: pipelineKey,
                  }}
                  rules={{
                    onPostCanvasResourcesReady,
                  }}
                  comments={{
                    commentsByShapeId,
                    onOpenCommentPanel: (sid) =>
                      setCommentPanelTarget({ kind: "shape", shapeId: sid }),
                  }}
                  onShapesDeleted={(deletedKeys) =>
                    // A deleted shape's comment thread has nothing left to point at.
                    setCommentPanelTarget((prev) =>
                      prev.kind === "shape" && deletedKeys.has(prev.shapeId)
                        ? { kind: "closed" }
                        : prev
                    )
                  }
                  onReady={(viewer) => {
                    const inst = viewer.current;
                    setOrnateViewer(inst);
                    // Same tick as viewer init — avoids a frame where explode merge is unset (effect cleanup race).
                    if (inst && client) {
                      inst.registerFileUrlExplodeMerge({
                        getURLFunc: getFileFromCDF(client),
                        getAnnotationsFunc: getAnnotationsFromCDF(client, diagramViews),
                        onAnnotationsLoad: blueprintOnAnnotationsLoad,
                        onAnnotationClick: handleAnnotationClick,
                      });
                    }
                    inst?.history.setAdapter(
                      createBlueprintHistoryAdapter({
                        getShapeRuleGroups: () => shapeRuleGroupsRef.current,
                        updateShapeRuleGroups: (updater) =>
                          setBlueprint((prev) =>
                            prev
                              ? {
                                  ...prev,
                                  shapeRuleGroups: updater(prev.shapeRuleGroups),
                                }
                              : prev
                          ),
                      })
                    );
                    // Recorded undo steps are the user's edits; hydration and housekeeping saves
                    // never record one, so they leave "Last edited" alone.
                    inst?.history.setUserEditListener(() => markUserEditRef.current());
                    viewer.current?.stage.on(viewer.current.SAVE_EVENT, (evt) => {
                      // Undo/redo changes what is stored, so it counts as an edit too.
                      if ((evt as { source?: string } | undefined)?.source === "history") {
                        markUserEditRef.current();
                      }
                      const v = viewer.current;
                      const exp = v?.export();
                      setShapes(exp);
                      setCanvasTick((n) => n + 1);
                      if (exp) {
                        canvasEmptiedByEditRef.current =
                          exp.length === 0 && canvasLoadSettledRef.current;
                        // Mark dirty synchronously — useEffect dirty tracking runs after this load effect.
                        markDirty(true);
                        lastLoadedOrnateShapesSignatureRef.current = shapesSignature(exp);
                        setBlueprint((prev) =>
                          prev
                            ? {
                                ...prev,
                                ornateShapes: exp,
                                defaultStyleAttributesByOrnateShapeId:
                                  v?.defaultStyleAttributesByOrnateShapeId ??
                                  prev.defaultStyleAttributesByOrnateShapeId,
                              }
                            : prev
                        );
                      }
                    });
                    viewer.current?.stage.on(
                      "explodePages",
                      (
                        evt: Konva.KonvaEventObject<unknown> & {
                          oldShapeId?: string;
                          newShapeIds?: string[];
                          removedShapeIds?: string[];
                        }
                      ) => {
                        const { oldShapeId, newShapeIds } = evt;
                        const removedShapeIds = evt.removedShapeIds ?? [];
                        if (!oldShapeId || !newShapeIds?.length) return;
                        const stage = viewer.current?.stage;
                        if (stage) {
                          for (const pageId of newShapeIds) {
                            const page = findKonvaNodeById(stage, pageId);
                            if (!page) continue;
                            const ids = suppressedIdsForSplitPages(page.attrs, oldShapeId);
                            if (ids.length > 0) page.setAttr("suppressedDiagramAnnotationIds", ids);
                          }
                        }
                        viewer.current?.remapDiagramLinkedParentFileIdsAfterExplode(
                          oldShapeId,
                          newShapeIds
                        );
                        // The original's annotation rects are gone (each page re-creates its own),
                        // so their rule-group entries go too instead of lingering in every save.
                        const withoutRemoved = (next: BlueprintDefinition): BlueprintDefinition => {
                          const groups = next.shapeRuleGroups ?? {};
                          if (!removedShapeIds.some((id) => id in groups)) return next;
                          const pruned = { ...groups };
                          for (const id of removedShapeIds) delete pruned[id];
                          return { ...next, shapeRuleGroups: pruned };
                        };
                        const migrate = (prev: BlueprintDefinition): BlueprintDefinition =>
                          withoutRemoved(migrateRuleGroups(prev));
                        const migrateRuleGroups = (
                          prev: BlueprintDefinition
                        ): BlueprintDefinition => {
                          const collected = collectRuleGroupIdsForExplodeMigration(
                            prev,
                            oldShapeId
                          );
                          const fromFileParents = getBulkRuleGroupIds(prev);
                          const fromBundles = getBundleBulkApplyRuleGroupIds(prev);
                          const merged = [
                            ...new Set([...collected, ...fromFileParents, ...fromBundles]),
                          ];
                          const ruleGroupById = new Map(
                            (prev.ruleGroups ?? []).map((g) => [g.id, g])
                          );
                          const rulesToApply = merged.filter((gid) => {
                            const g = ruleGroupById.get(gid);
                            return g !== undefined && g.enabled !== false;
                          });
                          if (!rulesToApply.length) return prev;
                          const { [oldShapeId]: _dropped, ...rest } = prev.shapeRuleGroups ?? {};
                          const migrated: Record<string, string[]> = {};
                          for (const id of newShapeIds) {
                            migrated[id] = [...rulesToApply];
                          }
                          return {
                            ...prev,
                            shapeRuleGroups: { ...rest, ...migrated },
                          };
                        };
                        // Same tick: the history step for this split is recorded right after this
                        // event, and its "after" rule groups are read from the ref (React has not
                        // re-rendered yet). Without this, redoing a split lost the pages' groups.
                        const current = blueprintForSaveRef.current;
                        if (current) {
                          const next = migrate(current);
                          if (next !== current) {
                            blueprintForSaveRef.current = next;
                            shapeRuleGroupsRef.current = next.shapeRuleGroups;
                          }
                        }
                        setBlueprint((prev) => (prev ? migrate(prev) : prev));
                      }
                    );
                    setShapes(viewer.current?.export());
                    setOrnateReadyGeneration((n) => n + 1);
                  }}
                  onTimeSeriesShapeAdded={onTimeSeriesShapeAdded}
                />
              </div>
            </div>
            <ShapeCommentPanel
              resourceLabel={commentPanelResourceLabel}
              blueprintExternalId={stableBlueprintExternalId}
              shapeId={commentPanelTarget.kind === "shape" ? commentPanelTarget.shapeId : null}
              panelView={commentPanelTarget.kind === "shape" ? "shape" : "hub"}
              commentsByShapeId={commentsByShapeId}
              blueprintName={blueprint?.name}
              getThreadResourceLabel={getThreadResourceLabel}
              onNavigateToHub={() => setCommentPanelTarget({ kind: "hub" })}
              onSelectShapeThread={(sid) => {
                setCommentPanelTarget({ kind: "shape", shapeId: sid });
                const viewer = ornateViewer?.current;
                viewer?.zoomToID(String(sid), {
                  scale: CLICK_ZOOM_SCALE,
                });
                // The thread's shape becomes the selection, so the card that returns after the
                // panel closes is that shape's, not the one selected before.
                if (viewer?.stage) {
                  const node = findKonvaNodeById(viewer.stage, String(sid));
                  viewer.transformer.setSelectedNodes(node ? [node as never] : []);
                }
              }}
              open={commentPanelTarget.kind !== "closed"}
              onClose={() => setCommentPanelTarget({ kind: "closed" })}
              mentionOptions={mentionOptions}
              canComment={canComment}
              ornateShapes={blueprint?.ornateShapes}
              ornateViewer={ornateViewer?.current ?? null}
              sdk={client ?? null}
              profileMap={profileMap}
              ornateShapesGeneration={ornateReadyGeneration}
              width={commentPanelWidth}
              onWidthChange={setCommentPanelWidth}
            />
            <ReportsModal
              visible={isReportsModalOpen}
              onClose={() => setIsReportsModalOpen(false)}
              blueprintExternalId={stableBlueprintExternalId}
              blueprintName={blueprint?.name ?? ""}
              savedByEmail={user?.email?.trim() || "unknown_user@example.com"}
            />
            <SaveBlueprintReportDialog
              open={atlasSaveReport !== null}
              onOpenChange={(open) => {
                if (!open) setAtlasSaveReport(null);
              }}
              markdown={atlasSaveReport?.markdown ?? ""}
              defaultName={atlasSaveReport?.title ?? ""}
              blueprintExternalId={stableBlueprintExternalId}
              blueprintName={blueprint?.name ?? ""}
              savedByEmail={user?.email?.trim() || "unknown_user@example.com"}
              onSaved={onAtlasReportSaved}
            />
          </div>
        </BlueprintAgentChatProvider>
      </RelationCardProvider>
    </PageWrapper>
  );
};

/**
 * RelationCardContent renders the floating RelationCard when a relation rule is clicked.
 * This component consumes RelationCardContext and fetches relation data.
 */
const RelationCardContent: React.FC = () => {
  const { cardState, closeRelationCard } = useRelationCardContext();
  const { data: instances = [], isLoading } = useRelationCardQuery(
    cardState.assetSpace || "",
    cardState.assetExternalId || "",
    cardState.relationView,
    cardState.relationLinkProperty,
    cardState.isOpen
  );
  // Escape closes it (unless something opened later is on top); a surface hides it meanwhile.
  useDismissOnEscape(closeRelationCard, cardState.isOpen);
  const surfaceOpen = useIsBlockingSurfaceOpen();

  if (!cardState.isOpen || !cardState.relationView || !cardState.relationLinkProperty) {
    return null;
  }

  return (
    <RelationCardWrapper hidden={surfaceOpen}>
      <RelationCard
        viewName={cardState.relationView.externalId}
        assetName={cardState.assetName}
        instances={instances}
        displayColumns={cardState.displayColumns || ["externalId", "name", "description"]}
        isLoading={isLoading}
        onClose={closeRelationCard}
        relationView={cardState.relationView}
      />
    </RelationCardWrapper>
  );
};

/**
 * Portal wrapper for the floating RelationCard to ensure proper z-index stacking.
 */
const RelationCardWrapper: React.FC<{ children: React.ReactNode; hidden: boolean }> = ({
  children,
  hidden,
}) => {
  if (typeof document === "undefined") return null;
  return createPortal(
    <div className={hidden ? "hidden" : "contents"} data-testid="relation-card-layer">
      {children}
    </div>,
    document.body
  );
};

export default BlueprintPage;
