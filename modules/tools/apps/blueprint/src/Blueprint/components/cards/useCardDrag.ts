import type React from "react";
import { useCallback, useRef } from "react";

const DRAG_IGNORE_SELECTOR =
  "button, [role='button'], input, label, [data-card-title], .cogs-dropdown";

export type CardDragHandlers = {
  onPointerDown: React.PointerEventHandler<HTMLElement>;
  onPointerMove: React.PointerEventHandler<HTMLElement>;
  onPointerUp: React.PointerEventHandler<HTMLElement>;
  onPointerCancel: React.PointerEventHandler<HTMLElement>;
};

export function useCardDrag(options: {
  position: { x: number; y: number };
  onMove?: (next: { x: number; y: number }) => void;
  onEnd?: () => void;
}): CardDragHandlers {
  const { position, onMove, onEnd } = options;
  const dragRef = useRef<{
    pointerId: number;
    startClientX: number;
    startClientY: number;
    startX: number;
    startY: number;
  } | null>(null);

  const onPointerDown = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      if (!onMove || e.button !== 0) return;
      if ((e.target as HTMLElement).closest(DRAG_IGNORE_SELECTOR)) return;
      e.currentTarget.setPointerCapture(e.pointerId);
      dragRef.current = {
        pointerId: e.pointerId,
        startClientX: e.clientX,
        startClientY: e.clientY,
        startX: position.x,
        startY: position.y,
      };
    },
    [onMove, position.x, position.y]
  );

  const onPointerMove = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      const d = dragRef.current;
      if (!d || !onMove || e.pointerId !== d.pointerId) return;
      onMove({
        x: d.startX + (e.clientX - d.startClientX),
        y: d.startY + (e.clientY - d.startClientY),
      });
    },
    [onMove]
  );

  const onPointerEnd = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      const d = dragRef.current;
      if (!d || e.pointerId !== d.pointerId) return;
      try {
        e.currentTarget.releasePointerCapture(e.pointerId);
      } catch {
        // already released
      }
      dragRef.current = null;
      onEnd?.();
    },
    [onEnd]
  );

  return {
    onPointerDown,
    onPointerMove,
    onPointerUp: onPointerEnd,
    onPointerCancel: onPointerEnd,
  };
}
