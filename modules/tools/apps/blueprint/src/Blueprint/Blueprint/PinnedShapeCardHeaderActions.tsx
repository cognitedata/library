import { ShapeLinkPopover } from "@/Blueprint/components/ShapeLinkPanel/ShapeLinkPopover";
import type { CogniteOrnate } from "@/ornate";
import { LockControl } from "@/ornate/react/components/context-menu/controls/lock-control";
import type Konva from "konva";
import { memo, useCallback, useRef } from "react";
import type { RefObject } from "react";

import { CommentControl, unavailableCommentButton } from "./CommentControl";
import { ShapeCardHeaderActions } from "./ShapeCardHeaderActions";
import {
  MoreActionsMenu,
  NOTHING_TO_CUSTOMIZE_REASON,
  customizeButton,
  shapeActionButton,
} from "./shape-actions";

export type PinnedShapeCardHeaderActionsProps = {
  shapeId: string;
  ornateViewerRef: RefObject<CogniteOrnate | undefined>;
  canDelete: boolean;
  canEdit?: boolean;
  onOpenCommentPanel?: (shapeId: string) => void;
  resolveCommentCount: (shapeId: string, node?: Konva.Node) => number;
  /** The app's single delete path (closes the card, offers Undo). */
  deleteShapes: (nodes: Konva.Node[]) => void;
  /** Toggles the card's Customize panel (must be referentially stable so the memo holds). */
  onChooseFields?: () => void;
};

/**
 * Stable header actions bar for pinned asset / time series cards (avoids remounting the Link
 * popup). Link opens the same panel as the Inspector, for the card's shape: the selection toolbar
 * hides while the card is open, so this is where its web links stay reachable. All five slots
 * always render (disabled with a reason when they don't apply), so the row never shifts.
 */
export const PinnedShapeCardHeaderActions = memo(function PinnedShapeCardHeaderActions({
  shapeId,
  ornateViewerRef,
  canDelete,
  canEdit = canDelete,
  onOpenCommentPanel,
  resolveCommentCount,
  deleteShapes,
  onChooseFields,
}: PinnedShapeCardHeaderActionsProps) {
  const nodeRef = useRef<Konva.Node | undefined>(undefined);
  const instance = ornateViewerRef.current;
  const node = instance?.getNodeById(shapeId, { silent: true }) ?? undefined;
  if (node) nodeRef.current = node;
  const stableNode = node ?? nodeRef.current;
  const nodes = stableNode ? [stableNode] : [];

  const onDelete = useCallback(() => {
    const target = ornateViewerRef.current?.getNodeById(shapeId, { silent: true });
    if (target) deleteShapes([target]);
  }, [ornateViewerRef, shapeId, deleteShapes]);

  const commentCount = resolveCommentCount(shapeId, stableNode);
  const showDelete = canDelete && stableNode != null;

  return (
    <ShapeCardHeaderActions
      linkControl={
        <ShapeLinkPopover
          ornate={instance ?? undefined}
          nodes={nodes}
          canEdit={canEdit}
          disabledReason={stableNode ? undefined : SHAPE_NOT_ON_CANVAS_REASON}
        />
      }
      commentControl={
        onOpenCommentPanel && instance ? (
          <CommentControl
            nodes={nodes}
            instance={instance}
            shapeId={shapeId}
            openCommentPanel={onOpenCommentPanel}
            commentCount={commentCount}
          />
        ) : (
          unavailableCommentButton()
        )
      }
      lockControl={
        instance && stableNode ? (
          <LockControl nodes={nodes} instance={instance} />
        ) : (
          shapeActionButton({
            label: "Lock",
            icon: "Unlock",
            disabledReason: SHAPE_NOT_ON_CANVAS_REASON,
          })
        )
      }
      customizeControl={customizeButton({
        onClick: onChooseFields,
        disabledReason: onChooseFields ? undefined : NOTHING_TO_CUSTOMIZE_REASON,
      })}
      moreControl={
        instance && stableNode ? (
          <MoreActionsMenu
            nodes={nodes}
            instance={instance}
            canEdit={canEdit}
            showEditActions={!instance.readOnly}
            canDelete={showDelete}
            onDelete={onDelete}
          />
        ) : (
          shapeActionButton({
            label: "More actions",
            icon: "EllipsisHorizontal",
            disabledReason: SHAPE_NOT_ON_CANVAS_REASON,
          })
        )
      }
    />
  );
});

/** The card's shape isn't on the canvas (yet): its slots stay in place, disabled. */
const SHAPE_NOT_ON_CANVAS_REASON = "Not on the canvas yet";
