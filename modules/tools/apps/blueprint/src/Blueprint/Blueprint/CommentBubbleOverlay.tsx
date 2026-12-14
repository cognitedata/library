import type { BlueprintComment } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate";
import type { MutableRefObject } from "react";

export type CommentBubbleOverlayProps = {
  ornateViewer: MutableRefObject<CogniteOrnate | undefined>;
  commentsByShapeId: Map<string, BlueprintComment[]>;
};

export function CommentBubbleOverlay({
  ornateViewer: _ornateViewer,
  commentsByShapeId: _commentsByShapeId,
}: CommentBubbleOverlayProps) {
  // Placeholder component - comment indicators are managed through the comments panel
  // In the future, visual indicators on shapes could be re-implemented here

  return null;
}
