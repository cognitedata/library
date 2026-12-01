/**
 * useResizablePanel Hook - Reusable panel resize logic
 *
 * Provides drag-to-resize functionality for side panels.
 * Used by ChartPreviewPanel and FilePreviewPanel.
 *
 * @module useResizablePanel
 */

import { useCallback, useEffect, useRef, useState } from 'react';

// ============================================================================
// Types
// ============================================================================

interface ResizablePanelOptions {
  /** Minimum panel width in pixels */
  minWidth?: number;
  /** Maximum panel width in pixels */
  maxWidth?: number;
  /** Default panel width in pixels */
  defaultWidth?: number;
  /** localStorage key for persisting width */
  storageKey?: string;
  /** Whether to resize from the left edge (default) or right edge */
  resizeFrom?: 'left' | 'right';
}

interface ResizablePanelResult {
  /** Current panel width */
  width: number;
  /** Whether the panel is currently being resized */
  isResizing: boolean;
  /** Ref to attach to the resize handle element */
  resizeRef: React.RefObject<HTMLButtonElement | null>;
  /** Mouse down handler for the resize handle */
  startResize: (e: React.MouseEvent) => void;
  /** Manually set the panel width */
  setWidth: (width: number) => void;
  /** Change the panel width by a signed number of pixels (clamped), e.g. for keyboard resizing */
  resizeBy: (deltaPx: number) => void;
  /** Reset to default width */
  resetWidth: () => void;
}

// ============================================================================
// Default Values
// ============================================================================

const DEFAULT_MIN_WIDTH = 320;
const DEFAULT_MAX_WIDTH = 800;
const DEFAULT_WIDTH = 480;

// ============================================================================
// Hook
// ============================================================================

/**
 * Hook for creating resizable panels with drag-to-resize functionality.
 *
 * @example
 * ```tsx
 * const { width, isResizing, resizeRef, startResize } = useResizablePanel({
 *   minWidth: 350,
 *   maxWidth: 800,
 *   defaultWidth: 480,
 *   storageKey: 'myPanelWidth',
 * });
 *
 * return (
 *   <div style={{ width }}>
 *     <ResizeHandle ref={resizeRef} onMouseDown={startResize} ... />
 *     {children}
 *   </div>
 * );
 * ```
 */
export function useResizablePanel(
  options: ResizablePanelOptions = {},
): ResizablePanelResult {
  const {
    minWidth = DEFAULT_MIN_WIDTH,
    maxWidth = DEFAULT_MAX_WIDTH,
    defaultWidth = DEFAULT_WIDTH,
    storageKey,
    resizeFrom = 'left',
  } = options;

  const resizeRef = useRef<HTMLButtonElement>(null);

  // Initialize width from localStorage or default
  const [width, setWidthState] = useState<number>(() => {
    if (storageKey) {
      try {
        const saved = localStorage.getItem(storageKey);
        if (saved) {
          const parsed = Number.parseInt(saved, 10);
          if (!Number.isNaN(parsed)) {
            return Math.min(Math.max(parsed, minWidth), maxWidth);
          }
        }
      } catch {
        // localStorage not available
      }
    }
    return defaultWidth;
  });

  const [isResizing, setIsResizing] = useState(false);

  // Clamp width to constraints
  const clampWidth = useCallback(
    (w: number) => Math.min(Math.max(w, minWidth), maxWidth),
    [minWidth, maxWidth],
  );

  // Set width with clamping
  const setWidth = useCallback(
    (newWidth: number) => {
      const clamped = clampWidth(newWidth);
      setWidthState(clamped);
      if (storageKey) {
        try {
          localStorage.setItem(storageKey, clamped.toString());
        } catch {
          // localStorage not available
        }
      }
    },
    [clampWidth, storageKey],
  );

  const resizeBy = useCallback(
    (deltaPx: number) => {
      setWidth(width + deltaPx);
    },
    [width, setWidth],
  );

  // Reset to default
  const resetWidth = useCallback(() => {
    setWidth(defaultWidth);
  }, [defaultWidth, setWidth]);

  // Start resize handler
  const startResize = useCallback((e: React.MouseEvent) => {
    e.preventDefault();
    setIsResizing(true);
  }, []);

  // Handle resize drag
  useEffect(() => {
    if (!isResizing) return;

    const handleMouseMove = (e: MouseEvent) => {
      let newWidth: number;

      if (resizeFrom === 'left') {
        // Panel is on right, resizing from left edge
        newWidth = window.innerWidth - e.clientX;
      } else {
        // Panel is on left, resizing from right edge
        newWidth = e.clientX;
      }

      setWidthState(clampWidth(newWidth));
    };

    const handleMouseUp = () => {
      setIsResizing(false);
      // Save to localStorage on mouse up
      if (storageKey) {
        try {
          localStorage.setItem(storageKey, width.toString());
        } catch {
          // localStorage not available
        }
      }
    };

    // Add event listeners
    document.addEventListener('mousemove', handleMouseMove);
    document.addEventListener('mouseup', handleMouseUp);

    // Prevent text selection while resizing
    document.body.style.userSelect = 'none';
    document.body.style.cursor = 'ew-resize';

    return () => {
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
      document.body.style.userSelect = '';
      document.body.style.cursor = '';
    };
  }, [isResizing, clampWidth, storageKey, width, resizeFrom]);

  return {
    width,
    isResizing,
    resizeRef,
    startResize,
    setWidth,
    resizeBy,
    resetWidth,
  };
}

// ============================================================================
// Keyboard Escape Hook
// ============================================================================

/**
 * Hook to handle Escape key press for closing panels.
 *
 * @param isOpen - Whether the panel is open
 * @param onClose - Callback to close the panel
 */
export function useEscapeKey(isOpen: boolean, onClose: () => void): void {
  useEffect(() => {
    if (!isOpen) return;

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        onClose();
      }
    };

    document.addEventListener('keydown', handleKeyDown);
    return () => document.removeEventListener('keydown', handleKeyDown);
  }, [isOpen, onClose]);
}
