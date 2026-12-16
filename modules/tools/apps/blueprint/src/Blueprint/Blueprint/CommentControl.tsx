import { shapeActionButton } from "@/Blueprint/Blueprint/shape-actions";
import type { ControlProps } from "@/ornate/react/components/context-menu/controls";

export type CommentControlProps = ControlProps & {
  openCommentPanel: (shapeId: string) => void;
  /** Open root comments on this shape */
  commentCount: number;
  /** When the Konva node is not resolved, use this shape key for the panel. */
  shapeId?: string;
};

/** Why the Comment slot is disabled: this blueprint view has no comment panel. */
export const COMMENTS_UNAVAILABLE_REASON = "Comments aren't available here";

/** The Comment slot when comments can't open; it keeps its place in the icon row. */
export const unavailableCommentButton = () =>
  shapeActionButton({
    label: "Comments",
    icon: "Comment",
    disabledReason: COMMENTS_UNAVAILABLE_REASON,
  });

export function CommentControl({
  nodes,
  instance: _instance,
  openCommentPanel,
  commentCount,
  shapeId: shapeIdProp,
}: CommentControlProps) {
  const shapeId = shapeIdProp ?? nodes[0]?.id();
  if (!shapeId) return unavailableCommentButton();
  return (
    <div className="relative flex flex-none items-center">
      {shapeActionButton({
        label: "Comments",
        icon: "Comment",
        onClick: () => openCommentPanel(shapeId),
      })}
      {commentCount > 0 ? (
        <span className="pointer-events-none absolute right-0 top-0 flex h-4 min-w-[16px] items-center justify-center rounded-full bg-emerald-600 px-1 text-[10px] font-semibold text-white">
          {commentCount > 99 ? "99+" : commentCount}
        </span>
      ) : null}
    </div>
  );
}
