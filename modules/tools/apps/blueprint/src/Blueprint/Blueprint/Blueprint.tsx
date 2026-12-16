import { ShapeLinkPopover } from "@/Blueprint/components/ShapeLinkPanel/ShapeLinkPopover";
import { useCanEditBlueprint } from "@/Blueprint/hooks/useCanEditBlueprint";
import { useCanvasShortcuts } from "@/Blueprint/hooks/useCanvasShortcuts";
import { useDeleteCanvasShapes } from "@/Blueprint/hooks/useDeleteCanvasShapes";
import { useLockedDragHint } from "@/Blueprint/hooks/useLockedDragHint";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import { useRelationCardContext } from "@/Blueprint/providers/RelationCardContext";
import { pendingToggleOnlyRef } from "@/Blueprint/state";
import type {
  BlueprintComment,
  BlueprintDefinition,
  PropertyBinding,
  RuleOutput,
} from "@/Blueprint/typings";
import { getLimits } from "@/app-config";
import type { CogniteOrnate, ToolNodeStyle, ToolType } from "@/ornate";
import { Rect } from "@/ornate";
import { VIEW_ONLY_REASON } from "@/ornate/actions/availability";
import {
  FAMILY_PROPS,
  type StyleFamily,
  applyStyleToNodes,
  diffStyle,
  readNodeStyle,
  styleFamilyOfNode,
  styleFamilyOfSelection,
  styleFamilyOfTool,
} from "@/ornate/actions/style";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import {
  allFrozen,
  attachmentSheet,
  buildNodeIndex,
  isNodeFrozen,
  reportFrozenSelection,
} from "@/ornate/lock/frozen";
import { Ornate } from "@/ornate/react";
import type { NodeStyle } from "@/ornate/react/components";
import { StyleSelector, Toolbar } from "@/ornate/react/components";
import { ActionIconButton } from "@/ornate/react/components/actions/action-ui";
import { UndoRedoButtons } from "@/ornate/react/components/actions/undo-redo-buttons";
import type { ControlProps } from "@/ornate/react/components/context-menu/controls";
import { LockControl } from "@/ornate/react/components/context-menu/controls/lock-control";
import { ToolboxSeparator } from "@/ornate/react/components/toolbar/elements";
import { useCanvasRedraw } from "@/ornate/react/use-canvas-redraw";
import { selectedShapesAtom } from "@/ornate/state";
import { applyTextEditForeColor } from "@/ornate/tools/text-tool/textEditSelection";
import { getDefaultToolStyles } from "@/ornate/utils/colors";
import { effectiveFontSize } from "@/ornate/utils/text-resize";
import { isUserHidden } from "@/ornate/visibility";
import { Icon } from "@cognite/cogs.js";
import type Konva from "konva";
import type React from "react";
import {
  startTransition,
  useCallback,
  useEffect,
  useImperativeHandle,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { MutableRefObject } from "react";
import { useRecoilState, useRecoilValue, useResetRecoilState, useSetRecoilState } from "recoil";
import { v4 as uuid } from "uuid";

import { TIME_SERIES_CHIP_COLOR, isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import {
  findKonvaNodeById,
  konvaNodeRuleKey,
  lookupRuleGroupResultsByShapeId,
  lookupShapeRecordByShapeId,
  ruleEvalShapeKeyCandidates,
} from "@/Blueprint/utils/rule-shape-keys";
import {
  pickAssetFirstAppliedRuleOutput,
  pickTsFirstAppliedRuleOutput,
} from "@/Blueprint/utils/rule-thresholds";
import { useIsBlockingSurfaceOpen } from "@/utils/blocking-surfaces";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { resolveTimeSeriesUnitLabel } from "@/utils/cdf/unit-label";
import { LAYERS } from "@/utils/layers";
import { createLogger } from "@/utils/logger";

import { AssetCard } from "@/Blueprint/AssetCard";
import {
  ASSET_CARD_SIZE,
  type StageRect,
  attachmentFor,
  clampCardPositionToViewport,
  clampDragPosition,
  inferAnchor,
  inflateStageRect,
  nearestPointOnRect,
  placeCard,
  positionFromAttachment,
  samePoint,
  timeSeriesCardSize,
} from "@/Blueprint/AssetCard/positionCard";
import { TimeSeriesCard } from "@/Blueprint/TimeSeriesCard";
import type { CogniteTimeSeriesInstance } from "@/Blueprint/hooks/useQuery/useAssetCardQuery";
import {
  type CardAttachment,
  type CardPin,
  floatingCardAtom,
  pinnedAssetCardsAtom,
  pinnedTimeSeriesCardsAtom,
  resolveRuleGraphBlueprint,
} from "@/Blueprint/state";
import { selectionKeyOf } from "@/Blueprint/utils/floating-card";
import { CanvasContextMenu } from "./CanvasContextMenu";
import { ToggleButton, useReapplyHiddenLayers } from "./CanvasLayerMenu";
import {
  ALL_LAYERS_VISIBLE,
  type CanvasLayerKey,
  type CanvasLayerStatus,
  setLayerVisible,
} from "./CanvasLayerMenu/layers";
import { CanvasToolHint } from "./CanvasToolHint";
import { CommentBubbleOverlay } from "./CommentBubbleOverlay";
import { CommentControl, unavailableCommentButton } from "./CommentControl";
import { DeleteLockedItemsDialog } from "./DeleteLockedItemsDialog";
import { EvalStatusSyncer } from "./EvalStatusSyncer";
import { LockBadgeOverlay } from "./LockBadgeOverlay";
import { PinnedShapeCardHeaderActions } from "./PinnedShapeCardHeaderActions";
import { RelationBadgeOverlay } from "./RelationBadgeOverlay";
import { TimeSeriesShapeOverlay } from "./TimeSeriesShapeOverlay";
import {
  applyRuleOutputToShape,
  collectTimeseriesIdsFromOrnateExport,
  getViewportBounds,
  isShapeInViewport,
  isViewportPaintPass,
  planCanvasPass,
} from "./blueprint-canvas.lib";
import { cardTargetNode } from "./card-selection";
import { BlueprintWrapper } from "./elements";
import {
  getEffectiveEnabledRuleGroupIds,
  mergeRelationOutputsIntoEvalRow,
  pruneEvalRowToEnabledGroups,
} from "./relation-eval-atom-merge";
import { linkDisabledReason, orderSelectionControls } from "./selection-controls";
import { CustomizeMenu, MoreActionsMenu } from "./shape-actions";
import {
  canvasRuleGroupResultsAtom,
  latestRuleEvaluationAtom,
  ruleEvaluationRequestedAtom,
} from "./state";
import {
  RULE_TOGGLE_CANVAS_VISIBLE_EVENT,
  TOGGLE_FETCH_SUPPRESS_MS,
  collectEnabledAssetScalarBindingPropertyKeys,
  useRuleGroupEvaluation,
} from "./useRuleGroupEvaluation";
import type { RuleGroupEvaluationExtras } from "./useRuleGroupEvaluation";
import {
  endUndoRulesPaintSpan,
  ruleFieldValuesByProperty,
  withUnevaluatedResultsCleared,
} from "./useRuleGroupEvaluation.lib";

function buildTimeSeriesCardAvoidRects(stage: Konva.Stage, node: Konva.Node): StageRect[] {
  const rect = node.getClientRect();
  const list: StageRect[] = [
    inflateStageRect({ x: rect.x, y: rect.y, width: rect.width, height: rect.height }, 24),
  ];
  const pid = node.attrs?.parentAssetShapeId as string | undefined;
  if (pid) {
    const parent = stage.findOne(`#${pid}`);
    if (parent) {
      const pr = parent.getClientRect();
      list.push(inflateStageRect({ x: pr.x, y: pr.y, width: pr.width, height: pr.height }, 16));
    }
  }
  return list;
}

const log = createLogger("Blueprint");

/** Imperative handle exposed via `ref` on the Blueprint component. */
export type BlueprintHandle = {
  /** Adds a TS shape to the canvas. With a parent, stacks above the asset; otherwise places at viewport center. */
  addTimeSeriesToCanvas: (
    timeSeries: import("@/utils/cdf/cdm-types").CogniteTimeSeriesInstance,
    parentShapeId?: string
  ) => string | null;
};

export type BlueprintCanvasProps = {
  blueprint?: BlueprintDefinition;
  /** Optional imperative handle ref for calling addTimeSeriesToCanvas externally */
  blueprintRef?: React.Ref<BlueprintHandle>;
  /** Ornate onReady and (if FILE_URL) annotation cycle complete. */
  isCanvasContentReady?: boolean;
  /** Bumps on new DMS snapshot; resets one-shot "resources settled" in children. */
  loadSessionId?: string;
};

export type BlueprintRulesProps = {
  /** Fires once per loadSessionId after first rule + TS fetches for this open (no re-fire on 45s refetch). */
  onPostCanvasResourcesReady?: () => void;
};

export type BlueprintCommentsProps = {
  /** Open root-comment count per shape (for context menu badge + bubbles). */
  commentsByShapeId?: Map<string, BlueprintComment[]>;
  onOpenCommentPanel?: (shapeId: string) => void;
};

export type BlueprintProps = {
  canvas: BlueprintCanvasProps;
  rules: BlueprintRulesProps;
  comments: BlueprintCommentsProps;
  onReady?: (viewer: MutableRefObject<CogniteOrnate | undefined>) => void;
  /** Fired when a new TS shape is created on the canvas (e.g. from the asset card). */
  /** Fired after shapes were deleted (any entry point) so the page can close related panels. */
  onShapesDeleted?: (deletedKeys: ReadonlySet<string>) => void;
  onTimeSeriesShapeAdded?: (payload: {
    timeseriesExternalId: string;
    shapeId: string;
    parentAssetShapeId?: string;
  }) => void;
};

/** Bump canvasApplyJobIdRef when user opens Navigator sections — cancels in-flight offscreen rule paint. */
const NAVIGATOR_SECTION_OPEN_EVENT = "navigator-section-open";

/** Wait for the next composited frame after Konva batchDraw (double-rAF). */
function waitForNextPaintFrame(): Promise<void> {
  return new Promise((resolve) => {
    requestAnimationFrame(() => {
      requestAnimationFrame(() => resolve());
    });
  });
}

const EMPTY_COMMENT_MAP = new Map<string, BlueprintComment[]>();

const Blueprint = ({
  canvas,
  rules,
  comments,
  onReady,
  onShapesDeleted,
  onTimeSeriesShapeAdded,
}: BlueprintProps) => {
  const { blueprint, blueprintRef, isCanvasContentReady = false, loadSessionId = "" } = canvas;
  const { onPostCanvasResourcesReady } = rules;
  const { commentsByShapeId = EMPTY_COMMENT_MAP, onOpenCommentPanel } = comments;
  const ornateViewer = useRef<CogniteOrnate | undefined>(undefined);
  // Each drawing family (shape / line / text) remembers its own style for the next drawing.
  const [toolStyles, setToolStyles] =
    useState<Record<StyleFamily, ToolNodeStyle>>(getDefaultToolStyles);
  const [isReady, setIsReady] = useState(false);
  const [loadedBlueprint, setLoadedBlueprint] = useState<BlueprintDefinition>();
  const [activeTool, setActiveTool] = useState<ToolType>("SELECT"); // Start with SELECT for easier shape selection
  const activeToolRef = useRef(activeTool);
  activeToolRef.current = activeTool;
  const [ruleGroupResults, setRuleGroupResults] = useState<Record<string, RuleOutput[]>>({});
  const ruleGroupResultsRef = useRef(ruleGroupResults);
  ruleGroupResultsRef.current = ruleGroupResults;
  const setRuleEvaluationRequested = useSetRecoilState(ruleEvaluationRequestedAtom);
  const setLatestRuleEvaluation = useSetRecoilState(latestRuleEvaluationAtom);
  const setCanvasRuleGroupResults = useSetRecoilState(canvasRuleGroupResultsAtom);
  const selectedNodes = useRecoilValue(selectedShapesAtom);
  const setSelectedShapes = useSetRecoilState(selectedShapesAtom);
  const [pinnedCards, setPinnedCards] = useRecoilState(pinnedAssetCardsAtom);
  const [pinnedTsCards, setPinnedTsCards] = useRecoilState(pinnedTimeSeriesCardsAtom);
  const [floatingCard, setFloatingCard] = useRecoilState(floatingCardAtom);
  const floatingCardRef = useRef(floatingCard);
  floatingCardRef.current = floatingCard;
  const resetFloatingCard = useResetRecoilState(floatingCardAtom);
  const resetSelection = useResetRecoilState(selectedShapesAtom);
  const canEdit = useCanEditBlueprint(blueprint);
  const unitCatalog = useUnitCatalog();
  const { openRelationCard } = useRelationCardContext();
  // A modal, drawer or overlay hides the cards and the selection toolbar until it closes.
  const surfaceOpen = useIsBlockingSurfaceOpen();

  const canDelete = canEdit;

  const isCardVisibleForSelection = useMemo(() => {
    const node = cardTargetNode(selectedNodes);
    if (!node?.id()) return false;
    const shapeId = konvaNodeRuleKey(node);
    if (node.attrs?.coreAssetExternalId && pinnedCards.some((c) => c.shapeId === shapeId)) {
      return true;
    }
    if (node.attrs?.coreTimeseriesExternalId && pinnedTsCards.some((c) => c.shapeId === shapeId)) {
      return true;
    }
    return false;
  }, [selectedNodes, pinnedCards, pinnedTsCards]);

  // The same view kinds the evaluator uses, so the card lists exactly the rules that run on assets.
  const ruleViewKinds = useRuleViewKinds(blueprint?.ruleGroups);
  const enabledAssetRuleContextFieldKeys = useMemo(
    () => collectEnabledAssetScalarBindingPropertyKeys(blueprint?.ruleGroups, ruleViewKinds),
    [blueprint?.ruleGroups, ruleViewKinds]
  );

  const addedTimeSeriesIds = useMemo(
    () => collectTimeseriesIdsFromOrnateExport(blueprint?.ornateShapes),
    [blueprint?.ornateShapes]
  );

  const addTimeSeriesToCanvas = useCallback(
    (timeSeries: CogniteTimeSeriesInstance, parentShapeId?: string): string | null => {
      const ornate = ornateViewer.current;
      if (!ornate?.stage) return null;
      const stage = ornate.stage;
      const tsExt = timeSeries.externalId ? String(timeSeries.externalId).trim() : "";
      const tsName = String(timeSeries.name || timeSeries.externalId || "").trim();
      if (tsExt || tsName) {
        const existingTsShape = stage.find(".drawing").find((n) => {
          if (!isTimeSeriesChip(n.attrs)) return false;
          const ext = String(n.attrs?.coreTimeseriesExternalId ?? "").trim();
          const name = String(n.attrs?.coreTimeseriesName ?? "").trim();
          return (tsExt && ext === tsExt) || (tsName && name === tsName);
        });
        if (existingTsShape?.id()) {
          return String(existingTsShape.id());
        }
      }

      const TS_BOX_HEIGHT = 24;
      const TS_GAP = 2;
      const UNLINKED_BOX_WIDTH = 200;
      const UNLINKED_STACK_GAP = 8;

      let px: number;
      let py: number;
      let boxWidth: number;
      let resolvedParentShapeId: string | undefined;

      if (parentShapeId) {
        const parent = stage.findOne(`#${parentShapeId}`);
        if (!parent) {
          log.warn("[addTimeSeriesToCanvas] Parent shape not found:", parentShapeId);
          return null;
        }
        // The box would join its parent's locked document and be frozen from the start.
        if (ornate.layers && isNodeFrozen(parent, buildNodeIndex(ornate))) {
          reportFrozenSelection(ornate, [parent]);
          return null;
        }

        const stackIndex = stage
          .find(".drawing")
          .filter(
            (n) => n.attrs?.parentAssetShapeId === parentShapeId && isTimeSeriesChip(n.attrs)
          ).length;

        const parentRect = parent.getClientRect({ relativeTo: parent.getLayer() ?? undefined });
        boxWidth = parentRect.width || 160;
        px = parent.x();
        py = parent.y() - (stackIndex + 1) * (TS_BOX_HEIGHT + TS_GAP);
        resolvedParentShapeId = parentShapeId;
      } else {
        const scale = stage.scaleX() || 1;
        const centerX = (stage.width() / 2 - stage.x()) / scale;
        const centerY = (stage.height() / 2 - stage.y()) / scale;
        const unlinkedStackIndex = stage
          .find(".drawing")
          .filter((n) => isTimeSeriesChip(n.attrs) && !n.attrs?.parentAssetShapeId).length;

        boxWidth = UNLINKED_BOX_WIDTH;
        px = centerX - boxWidth / 2;
        py =
          centerY - TS_BOX_HEIGHT / 2 + unlinkedStackIndex * (TS_BOX_HEIGHT + UNLINKED_STACK_GAP);
      }

      const newShape = new Rect({
        id: uuid(),
        x: px,
        y: py,
        width: boxWidth,
        height: TS_BOX_HEIGHT,
        fill: TIME_SERIES_CHIP_COLOR,
        stroke: TIME_SERIES_CHIP_COLOR,
        strokeWidth: 0,
        userGenerated: true,
        name: "drawing",
      });

      newShape.shape.setAttr("coreTimeseriesExternalId", timeSeries.externalId);
      newShape.shape.setAttr("coreTimeseriesSpace", timeSeries.space ?? getCdmSpace());
      newShape.shape.setAttr("coreTimeseriesName", tsName || timeSeries.externalId);
      newShape.shape.setAttr(
        "coreTimeseriesUnit",
        resolveTimeSeriesUnitLabel(timeSeries, unitCatalog) ?? ""
      );
      if (resolvedParentShapeId) {
        newShape.shape.setAttr("parentAssetShapeId", resolvedParentShapeId);
        const parent = stage.findOne(`#${resolvedParentShapeId}`);
        const sheetId =
          parent?.attrs?.parentFileId ??
          (parent && ornate.layers && attachmentSheet(parent, buildNodeIndex(ornate))?.id());
        if (sheetId != null) {
          newShape.shape.setAttr("parentFileId", sheetId);
        }
        if (typeof parent?.attrs?.pageNumber === "number") {
          newShape.shape.setAttr("pageNumber", parent.attrs.pageNumber);
        }
      }

      ornate.addShape([newShape]);
      ornate.emitSaveEvent({ history: HISTORY_LABELS.addTimeSeries });
      const shapeId = newShape.shape.id();
      if (tsExt && onTimeSeriesShapeAdded) {
        onTimeSeriesShapeAdded({
          timeseriesExternalId: tsExt,
          shapeId,
          parentAssetShapeId: resolvedParentShapeId,
        });
      }
      return shapeId;
    },
    [onTimeSeriesShapeAdded, unitCatalog]
  );

  // Expose addTimeSeriesToCanvas to parent components via blueprintRef
  useImperativeHandle(blueprintRef, () => ({ addTimeSeriesToCanvas }), [addTimeSeriesToCanvas]);

  // Clear rule cache when switching to another blueprint (identity = externalId).
  useEffect(() => {
    setRuleGroupResults({});
    setCanvasRuleGroupResults({});
  }, [blueprint?.externalId, setCanvasRuleGroupResults]);

  // Another blueprint, or leaving the page: no card or selection carries over.
  useEffect(
    () => () => {
      resetFloatingCard();
      resetSelection();
    },
    [blueprint?.externalId, resetFloatingCard, resetSelection]
  );

  useEffect(() => {
    // A relation card stays until the selection really changes (not on a repeat of the same one).
    const floating = floatingCardRef.current;
    if (floating?.kind === "relation") {
      if (floating.card.selectionKey === selectionKeyOf(selectedNodes)) return;
      setFloatingCard(null);
    }

    // Cards open for a single selection only; multi-select/select all/bulk insert open none.
    const selectedNode = cardTargetNode(selectedNodes);

    if (!selectedNode) {
      setPinnedCards([]);
      setPinnedTsCards([]);
      return;
    }

    if (selectedNode.attrs?.coreAssetExternalId) {
      const assetExternalId = String(selectedNode.attrs.coreAssetExternalId);
      const rawSpace = selectedNode.attrs?.coreAssetSpace;
      const assetSpace =
        rawSpace != null && String(rawSpace).trim() !== "" ? String(rawSpace) : undefined;
      const assetName = String(selectedNode.attrs.coreAssetName || "") || assetExternalId;
      const rect = selectedNode.getClientRect();
      const stage = ornateViewer.current?.stage;
      const { position, attachment } = placeCard(rect, stage, ASSET_CARD_SIZE);

      setPinnedTsCards([]);
      setPinnedCards([
        {
          id: uuid(),
          assetExternalId,
          assetSpace,
          assetName,
          shapeId: konvaNodeRuleKey(selectedNode),
          position,
          attachment,
        },
      ]);
      return;
    }

    if (selectedNode.attrs?.coreTimeseriesExternalId) {
      const timeSeriesExternalId = String(selectedNode.attrs.coreTimeseriesExternalId);
      const rawTsSpace = selectedNode.attrs?.coreTimeseriesSpace;
      const timeSeriesSpace =
        rawTsSpace != null && String(rawTsSpace).trim() !== "" ? String(rawTsSpace) : undefined;
      const timeSeriesName =
        String(selectedNode.attrs.coreTimeseriesName || "") || timeSeriesExternalId;
      const rect = selectedNode.getClientRect();
      const stage = ornateViewer.current?.stage;
      const cardSize = timeSeriesCardSize();
      const avoid = stage != null ? buildTimeSeriesCardAvoidRects(stage, selectedNode) : [];
      const { position, attachment } = placeCard(rect, stage, cardSize, [], avoid);
      const cardCenter = {
        x: position.x + cardSize.width / 2,
        y: position.y + cardSize.height / 2,
      };
      const linkAnchor = nearestPointOnRect(cardCenter, rect);

      setPinnedCards([]);
      setPinnedTsCards([
        {
          id: uuid(),
          timeSeriesExternalId,
          timeSeriesSpace,
          timeSeriesName,
          shapeId: konvaNodeRuleKey(selectedNode),
          position,
          attachment,
          linkAnchor,
        },
      ]);
      return;
    }

    setPinnedCards([]);
    setPinnedTsCards([]);
  }, [selectedNodes, setFloatingCard, setPinnedCards, setPinnedTsCards]);

  useEffect(() => {
    if (!isReady || !ornateViewer.current?.stage) return;
    const container = ornateViewer.current.stage.container();
    const handler = () => {
      setPinnedCards([]);
      setPinnedTsCards([]);
    };
    container.addEventListener("contextmenu", handler);
    return () => container.removeEventListener("contextmenu", handler);
  }, [isReady, setPinnedCards, setPinnedTsCards]);

  /** Clear Recoil selection when canvas resets (ContextMenu may not be mounted to hear nodes-update). */
  useEffect(() => {
    if (!isReady || !ornateViewer.current) return;
    const ornate = ornateViewer.current;
    const eventName = ornate.RESET_SELECTION_EVENT;
    const handler = () => {
      setSelectedShapes([]);
    };
    ornate.stage.on(eventName, handler);
    return () => {
      ornate.stage.off(eventName, handler);
    };
  }, [isReady, setSelectedShapes]);

  // Refs mirroring Recoil state so the pinned-card callbacks keep a stable identity
  // — otherwise their useCallback deps would flip on every pinned-card change.
  const pinnedCardsRef = useRef(pinnedCards);
  pinnedCardsRef.current = pinnedCards;
  const pinnedTsCardsRef = useRef(pinnedTsCards);
  pinnedTsCardsRef.current = pinnedTsCards;
  const tsCardSizesRef = useRef<Map<string, { width: number; height: number }>>(new Map());

  /**
   * Full placement: picks a side for each pinned card (avoiding shapes, other cards and the
   * toolbars) and records where it sits relative to its shape. Runs once after a card is pinned.
   */
  const placePinnedCards = useCallback(() => {
    const stage = ornateViewer.current?.stage;
    if (!stage) return;
    if (pinnedCardsRef.current.length === 0 && pinnedTsCardsRef.current.length === 0) {
      return;
    }

    if (pinnedCardsRef.current.length > 0) {
      setPinnedCards((prev) => {
        let changed = false;
        const next = prev.map((card) => {
          const node = findKonvaNodeById(stage, card.shapeId);
          if (!node) return card;
          const rect = node.getClientRect();
          const otherPins: CardPin[] = [
            ...prev
              .filter((entry) => entry.id !== card.id)
              .map((c) => ({ id: c.id, position: c.position })),
            ...pinnedTsCardsRef.current.map((c) => ({ id: c.id, position: c.position })),
          ];
          const { position, attachment } = placeCard(rect, stage, ASSET_CARD_SIZE, otherPins);
          const raw = node.attrs?.coreAssetSpace;
          const assetSpaceFromShape =
            raw != null && String(raw).trim() !== "" ? String(raw) : undefined;
          if (
            card.attachment &&
            samePoint(position, card.position) &&
            (assetSpaceFromShape ?? card.assetSpace) === card.assetSpace
          ) {
            return card;
          }
          changed = true;
          return {
            ...card,
            position,
            attachment,
            assetSpace: assetSpaceFromShape ?? card.assetSpace,
          };
        });
        return changed ? next : prev;
      });
    }

    if (pinnedTsCardsRef.current.length > 0) {
      setPinnedTsCards((prev) => {
        let changed = false;
        const next = prev.map((card) => {
          const node = findKonvaNodeById(stage, card.shapeId);
          if (!node) return card;
          const rect = node.getClientRect();
          const otherPins: CardPin[] = [
            ...pinnedCardsRef.current.map((c) => ({ id: c.id, position: c.position })),
            ...prev
              .filter((entry) => entry.id !== card.id)
              .map((c) => ({ id: c.id, position: c.position })),
          ];
          const cardSize = tsCardSizesRef.current.get(card.id) ?? timeSeriesCardSize();
          const avoid = buildTimeSeriesCardAvoidRects(stage, node);
          const { position, attachment } = placeCard(rect, stage, cardSize, otherPins, avoid);
          const rawTs = node.attrs?.coreTimeseriesSpace;
          const tsSpaceFromShape =
            rawTs != null && String(rawTs).trim() !== "" ? String(rawTs) : undefined;
          const cardCenter = {
            x: position.x + cardSize.width / 2,
            y: position.y + cardSize.height / 2,
          };
          const linkAnchor = nearestPointOnRect(cardCenter, rect);
          if (
            card.attachment &&
            samePoint(position, card.position) &&
            card.linkAnchor &&
            samePoint(linkAnchor, card.linkAnchor) &&
            (tsSpaceFromShape ?? card.timeSeriesSpace) === card.timeSeriesSpace
          ) {
            return card;
          }
          changed = true;
          return {
            ...card,
            position,
            attachment,
            timeSeriesSpace: tsSpaceFromShape ?? card.timeSeriesSpace,
            linkAnchor,
          };
        });
        return changed ? next : prev;
      });
    }
  }, [setPinnedCards, setPinnedTsCards]);

  /**
   * Keeps each pinned card positioned next to its shape as the canvas moves.
   * Time series cards are clamped to remain visible within the canvas viewport while their shape is on screen.
   */
  const followPinnedCards = useCallback(() => {
    const stage = ornateViewer.current?.stage;
    if (!stage) return;
    // Fast path: nothing pinned → skip all work. Without this, every redraw would call
    // setPinnedCards(prev => prev.map(...)) and re-render Blueprint.tsx.
    if (pinnedCardsRef.current.length === 0 && pinnedTsCardsRef.current.length === 0) {
      return;
    }

    if (pinnedCardsRef.current.length > 0) {
      setPinnedCards((prev) => {
        let changed = false;
        const next = prev.map((card) => {
          const node = findKonvaNodeById(stage, card.shapeId);
          if (!node) return card;
          const rect = node.getClientRect();
          const attachment =
            card.attachment ?? attachmentFor(rect, card.position, inferAnchor(rect, card.position));
          const position = positionFromAttachment(rect, attachment);
          const raw = node.attrs?.coreAssetSpace;
          const assetSpaceFromShape =
            raw != null && String(raw).trim() !== "" ? String(raw) : undefined;
          if (
            card.attachment &&
            samePoint(position, card.position) &&
            (assetSpaceFromShape ?? card.assetSpace) === card.assetSpace
          ) {
            return card;
          }
          changed = true;
          return {
            ...card,
            position,
            attachment,
            assetSpace: assetSpaceFromShape ?? card.assetSpace,
          };
        });
        return changed ? next : prev;
      });
    }

    if (pinnedTsCardsRef.current.length > 0) {
      setPinnedTsCards((prev) => {
        let changed = false;
        const next = prev.map((card) => {
          const node = findKonvaNodeById(stage, card.shapeId);
          if (!node) return card;
          const rect = node.getClientRect();
          const attachment =
            card.attachment ?? attachmentFor(rect, card.position, inferAnchor(rect, card.position));
          const rawPosition = positionFromAttachment(rect, attachment);
          const cardSize = tsCardSizesRef.current.get(card.id) ?? timeSeriesCardSize();
          const position = clampCardPositionToViewport(rawPosition, cardSize, stage, rect);
          const rawTs = node.attrs?.coreTimeseriesSpace;
          const tsSpaceFromShape =
            rawTs != null && String(rawTs).trim() !== "" ? String(rawTs) : undefined;
          const cardCenter = {
            x: position.x + cardSize.width / 2,
            y: position.y + cardSize.height / 2,
          };
          const linkAnchor = nearestPointOnRect(cardCenter, rect);
          if (
            card.attachment &&
            samePoint(position, card.position) &&
            card.linkAnchor &&
            samePoint(linkAnchor, card.linkAnchor) &&
            (tsSpaceFromShape ?? card.timeSeriesSpace) === card.timeSeriesSpace
          ) {
            return card;
          }
          changed = true;
          return {
            ...card,
            position,
            attachment,
            timeSeriesSpace: tsSpaceFromShape ?? card.timeSeriesSpace,
            linkAnchor,
          };
        });
        return changed ? next : prev;
      });
    }
  }, [setPinnedCards, setPinnedTsCards]);

  /** Records a card the user dragged as a new offset from its shape, so it stays there while following. */
  const attachmentForDraggedCard = useCallback(
    (shapeId: string, position: { x: number; y: number }, current?: CardAttachment) => {
      const stage = ornateViewer.current?.stage;
      const node = stage ? findKonvaNodeById(stage, shapeId) : undefined;
      if (!node) return current;
      const rect = node.getClientRect();
      return attachmentFor(rect, position, current?.anchor ?? inferAnchor(rect, position));
    },
    []
  );

  const pinnedTargetShapeKey = [
    ...pinnedCards.map((c) => c.shapeId),
    ...pinnedTsCards.map((c) => c.shapeId),
  ].join("|");

  /** `.ornate-context-menu` layout often lands one frame after pin placement; refresh positions when chrome can be measured. */
  useLayoutEffect(() => {
    if (!isReady || !ornateViewer.current?.stage) return;
    if (!pinnedTargetShapeKey) return;

    let raf1 = 0;
    let raf2 = 0;
    raf1 = requestAnimationFrame(() => {
      raf2 = requestAnimationFrame(() => {
        placePinnedCards();
      });
    });
    return () => {
      cancelAnimationFrame(raf1);
      cancelAnimationFrame(raf2);
    };
  }, [isReady, pinnedTargetShapeKey, placePinnedCards]);

  useCanvasRedraw(isReady ? ornateViewer.current : undefined, followPinnedCards);

  const canvasApplyJobIdRef = useRef(0);
  /** Serialized rule outputs from the last canvas apply — used to skip unchanged shapes. */
  const lastAppliedOutputSigRef = useRef<Map<string, string>>(new Map());
  /** Node each signature was painted on; a recreated node (undo) has to be painted again. */
  const lastPaintedNodeRef = useRef<Map<string, Konva.Node>>(new Map());
  /** Outputs of the newest rule evaluation, committed to state or not (feeds pan/zoom repaint). */
  const latestEvalOutputsRef = useRef<Record<string, RuleOutput[]>>({});
  /** Wall-clock timestamp (from performance.now()) of the last trigger-evaluation dispatch.
   *  Read by useRuleGroupEvaluation queryFn to compute an accurate request→start latency.
   *  Immune to the useEffect[evaluationQuery] listener-gap race that makes performance.mark
   *  accumulate stale entries. Reset to 0 after each queryFn reads it. */
  const lastEvalRequestedAtRef = useRef<number>(0);
  /** Set on trigger-evaluation; suppresses redundant fetchChanged eval for TOGGLE_FETCH_SUPPRESS_MS. */
  const lastRuleToggleAtRef = useRef<number>(0);
  /** Bindings from the latest eval pass (blueprintRef); React blueprint prop can lag after persist. */
  const lastEvalPropertyBindingsRef = useRef<Map<string, PropertyBinding[]>>(new Map());
  /** Defer + chunk large eval Recoil commits — spreading 1451 rule outputs blocks on first sidebar interaction. */
  const SIDEBAR_EVAL_DEFER_SHAPE_THRESHOLD = 150;
  const RULE_RESULTS_COMMIT_CHUNK = 50;
  const LARGE_EVAL_BG_COMMIT_DELAY_MS = 3_000;
  type PendingLargeEvalCommit = {
    allOutputs: Record<string, RuleOutput[]>;
    scheduleSidebarPublish?: () => void;
    running: boolean;
  };
  const pendingLargeEvalCommitRef = useRef<PendingLargeEvalCommit | null>(null);
  const pendingLargeEvalCommitTimerRef = useRef<number | undefined>(undefined);
  /** Bumped when navigator section opens to cancel any in-flight chunked commit loop. */
  const largeEvalCommitCancelGenerationRef = useRef(0);
  const deferredSidebarEvalPublishRef = useRef<(() => void) | null>(null);
  const deferredSidebarEvalPublishTimerRef = useRef<number | undefined>(undefined);
  const SIDEBAR_EVAL_PUBLISH_DEFER_MS = 120_000;

  const flushDeferredSidebarEvalPublish = useCallback(() => {
    if (deferredSidebarEvalPublishTimerRef.current !== undefined) {
      window.clearTimeout(deferredSidebarEvalPublishTimerRef.current);
      deferredSidebarEvalPublishTimerRef.current = undefined;
    }
    const publish = deferredSidebarEvalPublishRef.current;
    if (!publish) return;
    deferredSidebarEvalPublishRef.current = null;
    pendingToggleOnlyRef.current = false;
    setTimeout(publish, 0);
  }, []);

  useEffect(() => {
    const onFlush = () => flushDeferredSidebarEvalPublish();
    document.addEventListener("flush-deferred-sidebar-eval", onFlush);
    return () => document.removeEventListener("flush-deferred-sidebar-eval", onFlush);
  }, [flushDeferredSidebarEvalPublish]);

  const runLargeEvalCommitChunked = useCallback(
    async (pending: PendingLargeEvalCommit, _source: string) => {
      if (pending.running) return;
      pending.running = true;
      if (pendingLargeEvalCommitTimerRef.current !== undefined) {
        window.clearTimeout(pendingLargeEvalCommitTimerRef.current);
        pendingLargeEvalCommitTimerRef.current = undefined;
      }
      const cancelGeneration = largeEvalCommitCancelGenerationRef.current;
      const keys = Object.keys(pending.allOutputs);
      for (let i = 0; i < keys.length; i += RULE_RESULTS_COMMIT_CHUNK) {
        if (largeEvalCommitCancelGenerationRef.current !== cancelGeneration) {
          pending.running = false;
          return;
        }
        const slice: Record<string, RuleOutput[]> = {};
        for (const k of keys.slice(i, i + RULE_RESULTS_COMMIT_CHUNK)) {
          slice[k] = pending.allOutputs[k];
        }
        startTransition(() => {
          setRuleGroupResults((prev) => ({ ...prev, ...slice }));
          setCanvasRuleGroupResults((prev) => ({ ...prev, ...slice }));
        });
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
      pendingLargeEvalCommitRef.current = null;
      if (pending.scheduleSidebarPublish) {
        if (keys.length > SIDEBAR_EVAL_DEFER_SHAPE_THRESHOLD) {
          deferredSidebarEvalPublishRef.current = pending.scheduleSidebarPublish;
          if (deferredSidebarEvalPublishTimerRef.current === undefined) {
            deferredSidebarEvalPublishTimerRef.current = window.setTimeout(() => {
              const publish = deferredSidebarEvalPublishRef.current;
              deferredSidebarEvalPublishRef.current = null;
              deferredSidebarEvalPublishTimerRef.current = undefined;
              if (publish) publish();
            }, SIDEBAR_EVAL_PUBLISH_DEFER_MS);
          }
        } else {
          setTimeout(pending.scheduleSidebarPublish, 0);
        }
      }
    },
    [setRuleGroupResults, setCanvasRuleGroupResults]
  );

  const flushPendingLargeEvalCommit = useCallback(
    (source: string) => {
      const pending = pendingLargeEvalCommitRef.current;
      if (!pending) return;
      void runLargeEvalCommitChunked(pending, source);
    },
    [runLargeEvalCommitChunked]
  );

  useEffect(() => {
    const onFlush = () => flushPendingLargeEvalCommit("background-request");
    document.addEventListener("flush-deferred-eval-commit", onFlush);
    return () => document.removeEventListener("flush-deferred-eval-commit", onFlush);
  }, [flushPendingLargeEvalCommit]);

  useEffect(() => {
    const onNavigatorSectionOpen = () => {
      canvasApplyJobIdRef.current++;
      largeEvalCommitCancelGenerationRef.current++;
      if (pendingLargeEvalCommitTimerRef.current !== undefined) {
        window.clearTimeout(pendingLargeEvalCommitTimerRef.current);
        pendingLargeEvalCommitTimerRef.current = undefined;
      }
      const pending = pendingLargeEvalCommitRef.current;
      if (pending) {
        pending.running = false;
        pendingLargeEvalCommitTimerRef.current = window.setTimeout(() => {
          pendingLargeEvalCommitTimerRef.current = undefined;
          void runLargeEvalCommitChunked(pending, "navigator-deferred");
        }, 10_000);
      }
    };
    document.addEventListener(NAVIGATOR_SECTION_OPEN_EVENT, onNavigatorSectionOpen);
    return () => document.removeEventListener(NAVIGATOR_SECTION_OPEN_EVENT, onNavigatorSectionOpen);
  }, [runLargeEvalCommitChunked]);

  const applyCanvasUpdatesBatched = useCallback(
    async (
      outputs: Record<string, RuleOutput[]>,
      propertyBindingsByGroupId?: Map<string, PropertyBinding[]>,
      applyOptions?: {
        forceRepaint?: boolean;
        runPassSource?: string;
        evaluatedKeys?: Set<string>;
        fullPass?: boolean;
      }
    ) => {
      const ornate = ornateViewer.current;
      if (!ornate) return;

      if (propertyBindingsByGroupId) {
        lastEvalPropertyBindingsRef.current = propertyBindingsByGroupId;
      }

      const totalStart = performance.now();
      const jobId = ++canvasApplyJobIdRef.current;
      const stage = ornate.stage;
      const defaultStyleByShapeId = ornate.defaultStyleAttributesByOrnateShapeId ?? {};

      // Skip shapes whose rule output hasn't changed since the last apply.
      // Konva setAttrs on 3360 unchanged shapes costs 1.5–4s — this makes background passes ~0ms.
      // IMPORTANT: sigCache is NOT updated here — only after canvas paint commits (line ~931).
      // Updating sigCache before paint causes a race: if a newer job preempts this one at the
      // canvasApplyJobIdRef check, sigCache reflects "new values" but canvas still shows "old
      // values". The preempting job then sees changedOutputs=empty and skips the paint entirely,
      // leaving the canvas permanently out of sync with sigCache.
      const sigCache = lastAppliedOutputSigRef.current;
      const paintedNodes = lastPaintedNodeRef.current;
      const paintedNodeGone = (key: string) => !paintedNodes.get(key)?.getStage();
      const isViewportPass = isViewportPaintPass(applyOptions?.runPassSource);
      const { changedOutputs, pendingSigUpdates, clearKeys } = planCanvasPass({
        outputs,
        sigCache,
        paintedNodeGone,
        onForget: (key) => paintedNodes.delete(key),
        runPassSource: applyOptions?.runPassSource,
        forceRepaint: applyOptions?.forceRepaint,
        evaluatedKeys: applyOptions?.evaluatedKeys,
        fullPass: applyOptions?.fullPass,
        msSinceToggle: performance.now() - lastRuleToggleAtRef.current,
        toggleWindowMs: TOGGLE_FETCH_SUPPRESS_MS,
      });

      if (Object.keys(changedOutputs).length === 0) {
        document.dispatchEvent(new CustomEvent(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));
        return;
      }
      const effectiveOutputs = changedOutputs;

      // Single stage walk — avoid O(keys × findOne) which was ~1.2s for 3360 shapes.
      const lookupStart = performance.now();
      const shapeKeys = Object.keys(effectiveOutputs);
      const outputsKeySet = new Set(shapeKeys);
      const nodeByKey = new Map<string, Konva.Node>();
      const drawingNodes = stage.find(".drawing");
      const LOOKUP_YIELD = 150;
      for (let i = 0; i < drawingNodes.length; i++) {
        const node = drawingNodes[i];
        for (const key of ruleEvalShapeKeyCandidates(node, blueprint?.shapeRuleGroups)) {
          if (key && outputsKeySet.has(key)) {
            nodeByKey.set(key, node);
          }
        }
        if (i > 0 && i % LOOKUP_YIELD === 0) {
          await new Promise<void>((resolve) => setTimeout(resolve, 0));
          if (canvasApplyJobIdRef.current !== jobId) return;
        }
      }
      for (const key of shapeKeys) {
        if (!nodeByKey.has(key)) {
          const node = stage.findOne(`#${key}`);
          if (node) nodeByKey.set(key, node);
        }
      }
      const lookupMs = performance.now() - lookupStart;
      log.debug(
        `[Canvas update] Node lookup: ${nodeByKey.size} shapes in ${lookupMs.toFixed(0)}ms`
      );

      const applyChunk = (keys: string[]): boolean => {
        if (canvasApplyJobIdRef.current !== jobId) return false;
        const layersToRedraw = new Set<Konva.Layer>();
        const chunkStart = performance.now();
        let applyCount = 0;
        for (const shapeKey of keys) {
          const shape = nodeByKey.get(shapeKey);
          if (!shape) continue;
          const shapeOutputs = effectiveOutputs[shapeKey];
          const tsExt = shape.attrs.coreTimeseriesExternalId;
          const tsExtTrimmed =
            tsExt != null && String(tsExt).trim() ? String(tsExt).trim() : undefined;
          const layer = applyRuleOutputToShape(
            shape,
            shapeKey,
            shapeOutputs,
            defaultStyleByShapeId,
            {
              forceClear: clearKeys.has(shapeKey),
              ...(tsExtTrimmed && blueprint
                ? {
                    pickTsPaintOutput: (outputs) =>
                      pickTsFirstAppliedRuleOutput(blueprint, shapeKey, tsExtTrimmed, outputs),
                  }
                : {}),
              ...(!tsExtTrimmed && blueprint
                ? {
                    pickPaintOutput: (outputs) =>
                      pickAssetFirstAppliedRuleOutput(blueprint, shapeKey, outputs),
                  }
                : {}),
            }
          );
          if (layer) layersToRedraw.add(layer);
          applyCount++;
        }
        const applyMs = performance.now() - chunkStart;
        const redrawStart = performance.now();
        layersToRedraw.forEach((layer) => layer.batchDraw());
        const redrawMs = performance.now() - redrawStart;
        if (applyMs > 100 || redrawMs > 100) {
          log.debug(
            `[Canvas chunk] applied ${applyCount} shapes in ${applyMs.toFixed(0)}ms, redraw ${layersToRedraw.size} layers in ${redrawMs.toFixed(0)}ms`
          );
        }
        return true;
      };

      const processBatchesAsync = async (keys: string[], _batchType: "visible" | "offscreen") => {
        const _sched =
          typeof globalThis !== "undefined"
            ? (globalThis as typeof globalThis & { scheduler?: { yield?: () => Promise<void> } })
                .scheduler
            : undefined;
        for (let i = 0; i < keys.length; i += getLimits().canvasUpdateBatchSize) {
          if (canvasApplyJobIdRef.current !== jobId) return;
          const chunk = keys.slice(i, i + getLimits().canvasUpdateBatchSize);
          if (!applyChunk(chunk)) return;
          // scheduler.yield() yields sooner than setTimeout(0) when user input is pending
          if (typeof _sched?.yield === "function") {
            await _sched.yield();
          } else {
            await new Promise<void>((resolve) => setTimeout(resolve, 0));
          }
        }
      };

      const classifyStart = performance.now();
      const bounds = getViewportBounds(stage);
      const visible: string[] = [];
      const offscreen: string[] = [];
      const classifyEntries = [...nodeByKey];
      const CLASSIFY_YIELD = 100;
      for (let i = 0; i < classifyEntries.length; i++) {
        const [key, node] = classifyEntries[i];
        if (isShapeInViewport(node, stage, bounds)) visible.push(key);
        else offscreen.push(key);
        if (i > 0 && i % CLASSIFY_YIELD === 0) {
          await new Promise<void>((resolve) => setTimeout(resolve, 0));
          if (canvasApplyJobIdRef.current !== jobId) return;
        }
      }
      const classifyMs = performance.now() - classifyStart;

      const visibleStart = performance.now();
      if (visible.length > 0) {
        await processBatchesAsync(visible, "visible");
      }
      const applyVisibleMs = performance.now() - visibleStart;

      if (canvasApplyJobIdRef.current !== jobId) return;

      // Commit sig updates only for visible shapes — offscreen sigs are committed inside
      // runOffscreen after that phase completes. This keeps sigCache consistent with what's
      // actually on canvas: a preempted offscreen pass won't leave sigCache ahead of canvas.
      const visibleKeySet = new Set(visible);
      const pendingSigUpdatesMap = new Map(pendingSigUpdates);
      const commitSig = (key: string) => {
        const sig = pendingSigUpdatesMap.get(key);
        const node = nodeByKey.get(key);
        if (sig === undefined || !node) return;
        sigCache.set(key, sig);
        paintedNodes.set(key, node);
      };
      for (const key of visibleKeySet) commitSig(key);

      const totalMs = performance.now() - totalStart;
      log.debug(
        `Canvas update: visible ${visible.length} shapes in ${applyVisibleMs.toFixed(0)}ms (classify ${classifyMs.toFixed(0)}ms, lookup ${lookupMs.toFixed(0)}ms, total ${totalMs.toFixed(0)}ms, offscreen ${offscreen.length} deferred)`
      );

      // batchDraw() returns before the browser paints — align perf with perceived colors.
      await waitForNextPaintFrame();
      if (canvasApplyJobIdRef.current !== jobId) return;
      endUndoRulesPaintSpan(visibleKeySet);
      document.dispatchEvent(new CustomEvent(RULE_TOGGLE_CANVAS_VISIBLE_EVENT));

      const runOffscreen = () => {
        void (async () => {
          if (canvasApplyJobIdRef.current !== jobId) {
            return;
          }
          const offscreenStart = performance.now();
          await processBatchesAsync(offscreen, "offscreen");
          if (canvasApplyJobIdRef.current !== jobId) {
            return;
          }
          // Commit offscreen sigs only after their paint completes.
          for (const key of offscreen) {
            commitSig(key);
          }
          const offscreenMs = performance.now() - offscreenStart;
          log.debug(
            `Canvas update: offscreen ${offscreen.length} shapes in ${offscreenMs.toFixed(0)}ms`
          );
        })();
      };

      // A pan/zoom pass paints what came into view; the rest waits for the next move (its sig
      // stays uncommitted, so it is picked up then).
      if (offscreen.length === 0 || isViewportPass) return;

      const LARGE_OFFSCREEN_THRESHOLD = 500;
      if (offscreen.length > LARGE_OFFSCREEN_THRESHOLD) {
        // Painting 1000+ offscreen shapes blocks the main thread for seconds and races with
        // sidebar interaction. Visible shapes are already painted; offscreen colors apply when
        // shapes enter the viewport via the debounced pan/zoom repaint handler below.
        log.debug(
          `Canvas update: skipped offscreen paint for ${offscreen.length} shapes (threshold ${LARGE_OFFSCREEN_THRESHOLD})`
        );
        return;
      }

      // Small canvases: short defer so visible paint can commit first.
      const offscreenDeferMs = offscreen.length > 150 ? 30_000 : 2_000;
      setTimeout(runOffscreen, offscreenDeferMs);
    },
    [ornateViewer, blueprint]
  );

  const applyCanvasUpdatesBatchedRef = useRef(applyCanvasUpdatesBatched);
  applyCanvasUpdatesBatchedRef.current = applyCanvasUpdatesBatched;

  /**
   * Pan/zoom repaint: shapes and annotation boxes that come into view get their rule paint while
   * the view moves (throttled, one pass at a time) and once more when it settles.
   */
  useEffect(() => {
    if (!isReady || !ornateViewer.current) return;
    const stage = ornateViewer.current.stage;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let running = false;
    let dirty = false;
    let lastTrigger = "wheel";
    const VIEWPORT_RULE_PAINT_THROTTLE_MS = 250;

    const resolveOutputsForViewportPaint = (): Record<string, RuleOutput[]> => {
      const pending = pendingLargeEvalCommitRef.current;
      return {
        ...ruleGroupResultsRef.current,
        ...(pending?.allOutputs ?? {}),
        // The newest evaluation, also when its results are not committed to state yet.
        ...latestEvalOutputsRef.current,
      };
    };

    const run = () => {
      timer = undefined;
      const outputs = resolveOutputsForViewportPaint();
      if (Object.keys(outputs).length === 0) return;
      running = true;
      dirty = false;
      void applyCanvasUpdatesBatchedRef
        .current(outputs, lastEvalPropertyBindingsRef.current, {
          runPassSource: `viewport-${lastTrigger}`,
        })
        .finally(() => {
          running = false;
          if (dirty && timer === undefined) {
            timer = setTimeout(run, VIEWPORT_RULE_PAINT_THROTTLE_MS);
          }
        });
    };

    const scheduleViewportRulePaint = (trigger: string) => {
      lastTrigger = trigger;
      // A pass in flight is not restarted by every wheel tick; it reruns once when it ends.
      if (running) {
        dirty = true;
        return;
      }
      if (timer === undefined) timer = setTimeout(run, VIEWPORT_RULE_PAINT_THROTTLE_MS);
    };

    const onWheel = () => scheduleViewportRulePaint("wheel");
    const onDragmove = () => scheduleViewportRulePaint("dragmove");
    const onDragend = () => scheduleViewportRulePaint("dragend");
    stage.on("wheel", onWheel);
    stage.on("dragmove", onDragmove);
    stage.on("dragend", onDragend);
    stage.on("zoomed", onDragend);

    return () => {
      if (timer !== undefined) clearTimeout(timer);
      stage.off("wheel", onWheel);
      stage.off("dragmove", onDragmove);
      stage.off("dragend", onDragend);
      stage.off("zoomed", onDragend);
    };
  }, [isReady, blueprint?.shapeRuleGroups]);

  const evaluationQuery = useRuleGroupEvaluation(
    blueprint,
    undefined,
    undefined,
    isCanvasContentReady,
    (allOutputs, scheduleSidebarPublish, evalPropertyBindings, applyOptions) => {
      if (evalPropertyBindings) {
        lastEvalPropertyBindingsRef.current = evalPropertyBindings;
      }
      // Defer Recoil/React updates until visible paint — setRuleGroupResults was causing
      // BlueprintPage re-render storms during the rAF canvas loop (~5s TIME TO COLORS).
      // What this evaluation says is the truth for later pan/zoom passes right away, not only once
      // its results reach state: a pass built from older results would wipe the fresh paint.
      const committedOutputs =
        applyOptions?.fullPass && applyOptions.evaluatedKeys
          ? withUnevaluatedResultsCleared(allOutputs, applyOptions.evaluatedKeys, [
              ruleGroupResultsRef.current,
              pendingLargeEvalCommitRef.current?.allOutputs,
              latestEvalOutputsRef.current,
            ])
          : allOutputs;
      latestEvalOutputsRef.current = { ...latestEvalOutputsRef.current, ...committedOutputs };
      void applyCanvasUpdatesBatched(allOutputs, evalPropertyBindings, applyOptions).then(() => {
        const outputKeyCount = Object.keys(allOutputs).length;
        const isTogglePass = pendingToggleOnlyRef.current || applyOptions?.forceRepaint === true;
        if (outputKeyCount > SIDEBAR_EVAL_DEFER_SHAPE_THRESHOLD) {
          // Alerts read canvasRuleGroupResults when latestRuleEvaluation publish is skipped on
          // toggle — commit immediately so the badge does not stay at 0 until the 3s defer.
          if (isTogglePass && outputKeyCount > 0) {
            startTransition(() => {
              setCanvasRuleGroupResults((prev) => ({ ...prev, ...committedOutputs }));
            });
          }
          pendingLargeEvalCommitRef.current = {
            allOutputs: committedOutputs,
            scheduleSidebarPublish,
            running: false,
          };
          if (pendingLargeEvalCommitTimerRef.current === undefined) {
            pendingLargeEvalCommitTimerRef.current = window.setTimeout(() => {
              flushPendingLargeEvalCommit("background-timer");
            }, LARGE_EVAL_BG_COMMIT_DELAY_MS);
          }
          return;
        }
        startTransition(() => {
          setRuleGroupResults((prev) => ({ ...prev, ...committedOutputs }));
          setCanvasRuleGroupResults((prev) => ({ ...prev, ...committedOutputs }));
        });
        if (scheduleSidebarPublish) setTimeout(scheduleSidebarPublish, 0);
      });
    },
    lastEvalRequestedAtRef,
    lastRuleToggleAtRef,
    ornateViewer
  );
  const relationEvalExtras = evaluationQuery as typeof evaluationQuery & RuleGroupEvaluationExtras;

  const stageForRuleLookup = ornateViewer.current?.stage ?? null;

  const ruleOutputsForCard = useCallback(
    (shapeId: string | undefined) => {
      if (!shapeId) return undefined;
      return lookupRuleGroupResultsByShapeId(ruleGroupResults, shapeId, stageForRuleLookup);
    },
    [ruleGroupResults, stageForRuleLookup]
  );

  // The values the rules read for a shape: the asset card shows these for its rule fields.
  const evaluatedValuesByShape = evaluationQuery.data?.propertyBindingsByShape;
  const ruleFieldValuesForCard = useCallback(
    (shapeId: string | undefined) =>
      shapeId
        ? ruleFieldValuesByProperty(
            lookupShapeRecordByShapeId(evaluatedValuesByShape, shapeId, stageForRuleLookup)
          )
        : undefined,
    [evaluatedValuesByShape, stageForRuleLookup]
  );

  const onPostCanvasResourcesReadyRef = useRef(onPostCanvasResourcesReady);
  useEffect(() => {
    onPostCanvasResourcesReadyRef.current = onPostCanvasResourcesReady;
  }, [onPostCanvasResourcesReady]);

  const rulesSettledForLoadRef = useRef(false);
  const tsSettledForLoadRef = useRef(false);
  const reportedPostCanvasSessionRef = useRef<string | null>(null);

  useEffect(() => {
    rulesSettledForLoadRef.current = false;
    tsSettledForLoadRef.current = false;
    reportedPostCanvasSessionRef.current = null;
    latestEvalOutputsRef.current = {};
  }, [loadSessionId]);

  const tryReportPostCanvasResourcesReady = useCallback(() => {
    if (!loadSessionId) return;
    if (!isCanvasContentReady) return;
    if (!rulesSettledForLoadRef.current || !tsSettledForLoadRef.current) return;
    if (reportedPostCanvasSessionRef.current === loadSessionId) return;
    reportedPostCanvasSessionRef.current = loadSessionId;
    onPostCanvasResourcesReadyRef.current?.();
  }, [isCanvasContentReady, loadSessionId]);

  // Rule evaluation pushes results via setTimeout(0) from useRuleGroupEvaluation — wait until the
  // query is idle (not fetching) and one tick so callbacks run before we hide the loading overlay.
  useEffect(() => {
    if (!isCanvasContentReady) return;
    if (evaluationQuery.isPending || evaluationQuery.isFetching) return;

    const timeoutId = window.setTimeout(() => {
      rulesSettledForLoadRef.current = true;
      tryReportPostCanvasResourcesReady();
    }, 120);

    return () => window.clearTimeout(timeoutId);
  }, [
    isCanvasContentReady,
    evaluationQuery.isPending,
    evaluationQuery.isFetching,
    tryReportPostCanvasResourcesReady,
  ]);

  const handleTsPipelineSettled = useCallback(() => {
    tsSettledForLoadRef.current = true;
    tryReportPostCanvasResourcesReady();
  }, [tryReportPostCanvasResourcesReady]);

  const onRelationBadgeOutputsBatchReady = useCallback(
    (updates: ReadonlyMap<string, RuleOutput[]>) => {
      if (updates.size === 0) return;
      const ruleGraphBlueprint = resolveRuleGraphBlueprint(blueprint);
      const enabledGroupIds = getEffectiveEnabledRuleGroupIds(ruleGraphBlueprint);
      startTransition(() => {
        setLatestRuleEvaluation((prev) => {
          const map = new Map((prev ?? []).map((row) => [row.shapeKey, row]));
          for (const [shapeKey, outputs] of updates) {
            const existing = map.get(shapeKey) ?? { shapeKey, output: [], errors: [] };
            map.set(
              shapeKey,
              pruneEvalRowToEnabledGroups(
                mergeRelationOutputsIntoEvalRow(existing, outputs),
                enabledGroupIds
              )
            );
          }
          for (const [shapeKey, row] of map) {
            map.set(shapeKey, pruneEvalRowToEnabledGroups(row, enabledGroupIds));
          }
          return [...map.values()];
        });
      });
    },
    [setLatestRuleEvaluation, blueprint]
  );

  // `trigger-evaluation` is dispatched on every rule/bundle toggle. The ruleState cached-pass in
  // useRuleGroupEvaluation fires automatically from ruleEnabledSig changing (Recoil cascade), so
  // no refetch() is needed here. CDF data is kept fresh by the 45s refetchInterval.
  // We only set the busy indicator so the drawer banner appears immediately on toggle.
  useEffect(() => {
    const onTriggerEvaluation = () => {
      setRuleEvaluationRequested(true);
      const now = performance.now();
      lastEvalRequestedAtRef.current = now;
      lastRuleToggleAtRef.current = now;
    };
    document.addEventListener("trigger-evaluation", onTriggerEvaluation);
    return () => {
      document.removeEventListener("trigger-evaluation", onTriggerEvaluation);
    };
  }, [setRuleEvaluationRequested]);

  useEffect(() => {
    if (blueprint && loadedBlueprint?.id !== blueprint.id) {
      setLoadedBlueprint(blueprint);
    }
  }, [blueprint, loadedBlueprint]);
  // Style bar: shown for the style-bearing drawing tools, and for SELECT when the selection is
  // one kind of drawn shape. Edits update the default for new drawings and the selected shapes.
  const [styleRevision, setStyleRevision] = useState(0);
  // Undo, redo and link changes rewrite the selected shapes without a new selection; whether a
  // shape has a style (linked shapes have none) is re-read from its attrs on each `styleRevision`.
  const styleFamily = useMemo(() => {
    void styleRevision;
    if (!canEdit) return null;
    const toolFamily = styleFamilyOfTool(activeTool);
    if (toolFamily) return toolFamily;
    return activeTool === "SELECT" ? styleFamilyOfSelection(selectedNodes ?? []) : null;
  }, [canEdit, activeTool, selectedNodes, styleRevision]);

  const styleTargets = useMemo(() => {
    void styleRevision;
    return (selectedNodes ?? []).filter((n) => styleFamily && styleFamilyOfNode(n) === styleFamily);
  }, [selectedNodes, styleFamily, styleRevision]);
  const styleTargetsRef = useRef(styleTargets);
  styleTargetsRef.current = styleTargets;
  const styleFamilyRef = useRef(styleFamily);
  styleFamilyRef.current = styleFamily;
  const selectedNodesRef = useRef(selectedNodes);
  selectedNodesRef.current = selectedNodes;

  useEffect(() => {
    const viewer = ornateViewer.current;
    const saveEvent = viewer?.SAVE_EVENT;
    if (!isReady || !viewer?.stage?.on || !saveEvent) return undefined;
    const onSave = () => {
      if ((selectedNodesRef.current ?? []).length > 0) setStyleRevision((r) => r + 1);
    };
    viewer.stage.on(saveEvent, onSave);
    return () => {
      viewer.stage.off(saveEvent, onSave);
    };
  }, [isReady]);

  const displayedStyle = useMemo<NodeStyle | null>(() => {
    if (!styleFamily) return null;
    // `styleRevision` re-reads the selected shape after an edit changed its attributes.
    void styleRevision;
    // A selected shape of this kind shows its own style (e.g. a text's real font size), also
    // right after drawing it with the tool still active.
    const source: ToolNodeStyle = styleTargets[0]
      ? readNodeStyle(styleTargets[0], styleFamily)
      : toolStyles[styleFamily];
    if (
      styleFamily === "text" &&
      styleTargets.some((node) => node.attrs.manualLink === "timeseries")
    ) {
      return { fontSize: source.fontSize };
    }
    const shown: NodeStyle = {};
    for (const prop of FAMILY_PROPS[styleFamily]) {
      if (source[prop] !== undefined) (shown as Record<string, unknown>)[prop] = source[prop];
    }
    return shown;
  }, [styleFamily, activeTool, styleTargets, toolStyles, styleRevision]);
  const displayedStyleRef = useRef(displayedStyle);
  displayedStyleRef.current = displayedStyle;

  const handleStyleChange = useCallback((nextStyle: ToolNodeStyle) => {
    const viewer = ornateViewer.current;
    const patch = diffStyle(displayedStyleRef.current ?? {}, nextStyle);
    if (patch.fill) applyTextEditForeColor(patch.fill);
    try {
      if (viewer) applyStyleToNodes(viewer, styleTargetsRef.current, patch);
    } finally {
      // Even if writing to the shapes failed part way, re-read them so the bar shows the truth.
      setStyleRevision((r) => r + 1);
    }
    // While just selecting, edits belong to the selected shapes only, not to the next drawing;
    // except a text's size, which is remembered as the size of the next text.
    const toolFamily = styleFamilyOfTool(activeToolRef.current);
    const rememberedFamily =
      toolFamily ??
      (styleFamilyRef.current === "text" && patch.fontSize !== undefined ? "text" : null);
    if (rememberedFamily) {
      // Only what the user changed, and only the properties this family has.
      const own: ToolNodeStyle = {};
      const rememberedProps = toolFamily ? FAMILY_PROPS[toolFamily] : (["fontSize"] as const);
      for (const prop of rememberedProps) {
        if (patch[prop] !== undefined) (own as Record<string, unknown>)[prop] = patch[prop];
      }
      // The text tool's size is what new text measures on screen; a size picked for a selected
      // text is in canvas units, so convert it at the current zoom.
      if (own.fontSize !== undefined && styleTargetsRef.current.length > 0 && viewer) {
        const onScreen = Number(own.fontSize) * (viewer.stage?.scaleX?.() || 1);
        if (Number.isFinite(onScreen)) own.fontSize = String(Math.max(1, Math.round(onScreen)));
      }
      if (Object.keys(own).length > 0) {
        setToolStyles((prev) => ({
          ...prev,
          [rememberedFamily]: { ...prev[rememberedFamily], ...own },
        }));
      }
    }
  }, []);

  // Resizing a selected text sets the size of the next text, and refreshes the style bar.
  useEffect(() => {
    const viewer = ornateViewer.current;
    const transformer = viewer?.transformer;
    if (!isReady || !viewer || !transformer?.on) return undefined;
    const onTransformEnd = () => {
      setStyleRevision((r) => r + 1);
      const text = transformer.nodes().find((n) => styleFamilyOfNode(n) === "text");
      if (!text) return;
      const onScreen = Math.round(effectiveFontSize(text) * (viewer.stage?.scaleX?.() || 1));
      if (!Number.isFinite(onScreen)) return;
      const fontSize = String(Math.max(1, onScreen));
      setToolStyles((prev) =>
        prev.text.fontSize === fontSize ? prev : { ...prev, text: { ...prev.text, fontSize } }
      );
    };
    transformer.on("transformend", onTransformEnd);
    return () => {
      transformer.off("transformend", onTransformEnd);
    };
  }, [isReady]);

  // The viewer's drawing tools read `viewer.style`; keep it on the active tool's family.
  useEffect(() => {
    const viewer = ornateViewer.current;
    const family = styleFamilyOfTool(activeTool);
    if (viewer && family) viewer.style = { ...toolStyles[family] };
  }, [activeTool, toolStyles, isReady]);

  // Why the style panel is inert: view-only canvas, or every selected shape is locked.
  const styleDisabledReason = useMemo(() => {
    const viewer = ornateViewer.current;
    if (!viewer || !displayedStyle) return undefined;
    if (viewer.readOnly) return VIEW_ONLY_REASON;
    if (activeTool === "SELECT" && styleTargets.length > 0 && viewer.layers) {
      return allFrozen(styleTargets, buildNodeIndex(viewer)) ? "Locked" : undefined;
    }
    return undefined;
    // `styleRevision` re-checks after edits; `isReady` covers the viewer mounting.
  }, [displayedStyle, activeTool, styleTargets, styleRevision, isReady]);

  const secondaryToolbar = useMemo(() => {
    if (!displayedStyle) return null;
    return (
      <StyleSelector
        style={displayedStyle}
        onChange={handleStyleChange}
        disabledReason={styleDisabledReason}
      />
    );
  }, [displayedStyle, handleStyleChange, styleDisabledReason]);

  // The Inspector's Link panel, behind the toolbar's Link button.
  const LinkControl: React.FC<ControlProps> = useCallback(
    ({ nodes, instance }) => (
      <ShapeLinkPopover
        ornate={instance}
        nodes={nodes}
        canEdit={canEdit}
        disabledReason={linkDisabledReason(nodes)}
      />
    ),
    [canEdit]
  );

  const CommentPanelControl: React.FC<ControlProps> = useCallback(
    ({ nodes, instance }) => {
      if (!onOpenCommentPanel) return unavailableCommentButton();
      const sid = nodes[0] ? konvaNodeRuleKey(nodes[0]) : "";
      if (!sid) return unavailableCommentButton();
      const roots = commentsByShapeId.get(sid) ?? [];
      const count = roots.filter((r) => !r.parentCommentExternalId && !r.resolved).length;
      return (
        <CommentControl
          nodes={nodes}
          instance={instance}
          shapeId={sid}
          openCommentPanel={onOpenCommentPanel}
          commentCount={count}
        />
      );
    },
    [commentsByShapeId, onOpenCommentPanel]
  );

  const resolveCommentCount = useCallback(
    (shapeId: string, node?: Konva.Node) => {
      const keys = node ? ruleEvalShapeKeyCandidates(node, blueprint?.shapeRuleGroups) : [shapeId];
      for (const key of keys) {
        const roots = commentsByShapeId.get(key);
        if (!roots?.length) continue;
        return roots.filter((r) => !r.parentCommentExternalId && !r.resolved).length;
      }
      return 0;
    },
    [blueprint?.shapeRuleGroups, commentsByShapeId]
  );

  const deleteShapes = useDeleteCanvasShapes(ornateViewer, onShapesDeleted);

  // Sheet, arrange, check for updates and delete, in the same menu (and order) as the card headers.
  const MoreSelectionControl: React.FC<ControlProps> = useCallback(
    ({ nodes, instance }) => (
      <MoreActionsMenu
        nodes={nodes}
        instance={instance}
        canEdit={canEdit}
        showEditActions={canEdit}
        canDelete={canDelete}
        onDelete={deleteShapes}
      />
    ),
    [canEdit, canDelete, deleteShapes]
  );

  const [layerStatus, setLayerStatus] = useState<CanvasLayerStatus>(ALL_LAYERS_VISIBLE);
  const handleToggleLayer = useCallback(
    (layer: CanvasLayerKey) => {
      const next = !layerStatus[layer];
      const stage = ornateViewer.current?.stage;
      if (stage) setLayerVisible(stage, layer, next);
      setLayerStatus((prev) => ({ ...prev, [layer]: next }));
    },
    [layerStatus]
  );

  useReapplyHiddenLayers(isReady ? ornateViewer.current : undefined, layerStatus);

  useEffect(() => {
    if (!canEdit && activeTool !== "HAND" && activeTool !== "SELECT") {
      setActiveTool("SELECT");
    }
  }, [canEdit, activeTool]);

  const canvasTools = useMemo(
    () =>
      canEdit
        ? (["SELECT", "HAND", "DIVIDER", "RECT", "CIRCLE", "LINE", "PATH", "TEXT"] as const)
        : (["SELECT", "HAND"] as const),
    [canEdit]
  );

  useLockedDragHint(ornateViewer, isReady);

  useCanvasShortcuts({
    ornateViewerRef: ornateViewer,
    isReady,
    canDelete,
    deleteShapes,
  });

  return (
    <BlueprintWrapper>
      <EvalStatusSyncer
        queryIsPending={evaluationQuery.isPending}
        queryIsFetching={evaluationQuery.isFetching}
      />
      {(evaluationQuery.isLoading || evaluationQuery.isFetching) && (
        <div
          style={{
            position: "absolute",
            bottom: 16,
            right: 16,
            zIndex: LAYERS.canvasChrome,
          }}
        >
          <Icon type="Loader" />
        </div>
      )}
      <Ornate
        shapes={[]}
        activeTool={activeTool}
        readOnly={!canEdit}
        onReady={(instance) => {
          ornateViewer.current = instance;
          setIsReady(true);
          if (onReady) {
            onReady(ornateViewer);
          }
        }}
        contextMenuProps={{
          visible: !isCardVisibleForSelection && !surfaceOpen,
          additionalControls: () =>
            orderSelectionControls({
              link: LinkControl,
              comments: CommentPanelControl,
              lock: LockControl,
              customize: CustomizeMenu,
              more: MoreSelectionControl,
            }),
        }}
      />
      {isReady && onOpenCommentPanel && (
        <CommentBubbleOverlay ornateViewer={ornateViewer} commentsByShapeId={commentsByShapeId} />
      )}
      <CanvasToolHint activeTool={activeTool} />
      <Toolbar
        activeTool={activeTool}
        setActiveTool={setActiveTool}
        trailingSlot={
          <>
            {isReady && canEdit && ornateViewer.current ? (
              <>
                <UndoRedoButtons history={ornateViewer.current.history} />
                <ToolboxSeparator />
              </>
            ) : null}
            <ToggleButton layerStatus={layerStatus} onToggleLayer={handleToggleLayer} />
            <ActionIconButton
              action="recenter"
              tooltipPosition="right"
              nowrap
              onClick={() => ornateViewer.current?.zoomToFitContent()}
            />
          </>
        }
        tools={[...canvasTools]}
        secondaryToolbar={secondaryToolbar}
      />
      <CanvasContextMenu
        ornateViewerRef={ornateViewer}
        isReady={isReady}
        canDelete={canDelete}
        deleteShapes={deleteShapes}
      />
      <DeleteLockedItemsDialog />
      {/* Hidden, not unmounted, while a surface is open: a dialog opened from a card stays up. */}
      <div className={surfaceOpen ? "hidden" : "contents"} data-testid="floating-cards">
        {pinnedCards.map((card) => (
          <AssetCard
            key={card.id}
            assetExternalId={card.assetExternalId}
            assetSpace={card.assetSpace}
            assetName={card.assetName}
            position={card.position}
            blueprint={blueprint}
            ruleOutputs={ruleOutputsForCard(card.shapeId)}
            ruleContextFieldKeys={enabledAssetRuleContextFieldKeys}
            ruleFieldValues={ruleFieldValuesForCard(card.shapeId)}
            parentShapeId={card.shapeId}
            addedTimeSeriesIds={addedTimeSeriesIds}
            onAddTimeSeriesToCanvas={
              canEdit ? (ts) => addTimeSeriesToCanvas(ts, card.shapeId) : undefined
            }
            onPositionChange={(position) => {
              // Kept inside the canvas, like the time series card.
              const stage = ornateViewer.current?.stage;
              const clampedPos = stage
                ? clampDragPosition(position, ASSET_CARD_SIZE, stage)
                : position;
              setPinnedCards((prev) =>
                prev.map((c) =>
                  c.id === card.id
                    ? {
                        ...c,
                        position: clampedPos,
                        attachment: attachmentForDraggedCard(c.shapeId, clampedPos, c.attachment),
                      }
                    : c
                )
              );
            }}
            onClose={() => setPinnedCards((prev) => prev.filter((entry) => entry.id !== card.id))}
            headerActions={({ onChooseFields }) =>
              card.shapeId ? (
                <PinnedShapeCardHeaderActions
                  shapeId={card.shapeId}
                  ornateViewerRef={ornateViewer}
                  canDelete={canDelete}
                  canEdit={canEdit}
                  onOpenCommentPanel={onOpenCommentPanel}
                  resolveCommentCount={resolveCommentCount}
                  deleteShapes={deleteShapes}
                  onChooseFields={onChooseFields}
                />
              ) : undefined
            }
          />
        ))}
        {pinnedTsCards.map((card) => {
          const stage = ornateViewer.current?.stage;
          const node = stage && card.shapeId ? findKonvaNodeById(stage, card.shapeId) : undefined;
          const shapeRect = node ? node.getClientRect() : null;
          const isShapeHidden = Boolean(
            node &&
              (isUserHidden(node) || (typeof node.isVisible === "function" && !node.isVisible()))
          );
          const stageBounds = stage ? { width: stage.width(), height: stage.height() } : null;
          return (
            <TimeSeriesCard
              key={card.id}
              card={card}
              ornateViewerRef={ornateViewer}
              blueprint={blueprint}
              ruleOutputs={ruleOutputsForCard(card.shapeId)}
              shapeRect={shapeRect}
              isShapeHidden={isShapeHidden}
              stageBounds={stageBounds}
              maxHeight={stage ? stage.height() : undefined}
              onCardSizeChange={(size) => {
                tsCardSizesRef.current.set(card.id, size);
                followPinnedCards();
              }}
              onPositionChange={(position) => {
                const cardSize = tsCardSizesRef.current.get(card.id) ?? timeSeriesCardSize();
                const clampedPos = stage ? clampDragPosition(position, cardSize, stage) : position;
                setPinnedTsCards((prev) =>
                  prev.map((c) =>
                    c.id === card.id
                      ? {
                          ...c,
                          position: clampedPos,
                          attachment: attachmentForDraggedCard(c.shapeId, clampedPos, c.attachment),
                        }
                      : c
                  )
                );
              }}
              onClose={() => {
                tsCardSizesRef.current.delete(card.id);
                setPinnedTsCards((prev) => prev.filter((entry) => entry.id !== card.id));
              }}
              headerActions={({ onChooseFields }) =>
                card.shapeId ? (
                  <PinnedShapeCardHeaderActions
                    shapeId={card.shapeId}
                    ornateViewerRef={ornateViewer}
                    canDelete={canDelete}
                    canEdit={canEdit}
                    onOpenCommentPanel={onOpenCommentPanel}
                    resolveCommentCount={resolveCommentCount}
                    deleteShapes={deleteShapes}
                    onChooseFields={onChooseFields}
                  />
                ) : undefined
              }
            />
          );
        })}
      </div>
      {isReady && (
        <TimeSeriesShapeOverlay
          ornateViewer={ornateViewer}
          blueprint={resolveRuleGraphBlueprint(blueprint)}
          isStageReadyForTs={isCanvasContentReady}
          loadSessionId={loadSessionId}
          onTsPipelineSettled={handleTsPipelineSettled}
          ruleOutputsFor={ruleOutputsForCard}
        />
      )}
      {isReady && (
        <RelationBadgeOverlay
          ornateViewer={ornateViewer}
          blueprint={blueprint}
          isStageReady={isCanvasContentReady}
          loadSessionId={loadSessionId}
          relationCacheEpoch={relationEvalExtras.relationCacheEpoch}
          overlayRulesEpoch={relationEvalExtras.overlayRulesEpoch}
          relationDataCacheRef={relationEvalExtras.relationDataCacheRef}
          relationDataByDedupeRef={relationEvalExtras.relationDataByDedupeRef}
          shapeLinkedRefByShapeKeyRef={relationEvalExtras.shapeLinkedRefByShapeKeyRef}
          openRelationCard={openRelationCard}
          onBadgeOutputsBatchReady={onRelationBadgeOutputsBatchReady}
        />
      )}
      {isReady && (
        <LockBadgeOverlay
          ornateViewer={ornateViewer}
          isStageReady={isCanvasContentReady}
          loadSessionId={loadSessionId}
        />
      )}
    </BlueprintWrapper>
  );
};

export default Blueprint;
