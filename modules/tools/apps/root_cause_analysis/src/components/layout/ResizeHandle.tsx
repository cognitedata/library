import type { KeyboardEvent, MouseEvent, Ref } from 'react';

import { cn } from '@/lib/utils';

/** Pixels the panel grows or shrinks per arrow-key press. */
const KEY_STEP_PX = 16;

export interface ResizeHandleProps {
  ref?: Ref<HTMLButtonElement>;
  /** Accessible name, for example "Resize evidence preview". */
  label: string;
  /** Edge of the panel that carries the handle. */
  edge: 'left' | 'right';
  isResizing: boolean;
  onMouseDown: (event: MouseEvent<HTMLElement>) => void;
  /** Called with a signed width change in pixels; positive widens the panel. */
  onResizeBy: (deltaPx: number) => void;
  /** Extra classes, for example the hover color. */
  className?: string;
  /** Classes added while a drag is in progress. */
  activeClassName?: string;
}

/**
 * Drag handle on the edge of a resizable side panel. Pointer users drag it; keyboard users focus it and press
 * the left or right arrow key.
 */
export function ResizeHandle({
  ref,
  label,
  edge,
  isResizing,
  onMouseDown,
  onResizeBy,
  className,
  activeClassName,
}: ResizeHandleProps) {
  const handleKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') {
      return;
    }
    event.preventDefault();
    const growsToTheRight = event.key === 'ArrowRight';
    const widens = edge === 'right' ? growsToTheRight : !growsToTheRight;
    onResizeBy(widens ? KEY_STEP_PX : -KEY_STEP_PX);
  };

  return (
    <button
      ref={ref}
      type="button"
      aria-label={label}
      title="Drag or use the arrow keys to resize"
      onMouseDown={onMouseDown}
      onKeyDown={handleKeyDown}
      className={cn(
        'absolute top-0 z-10 h-full w-1.5 cursor-ew-resize focus-visible:bg-primary/40 focus-visible:outline-none',
        edge === 'left' ? 'left-0' : 'right-0',
        className,
        isResizing && activeClassName,
      )}
    />
  );
}
