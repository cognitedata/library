/**
 * useResizablePanel Hook - Reusable panel resize logic
 *
 * Provides drag-to-resize functionality for side panels.
 * Used by EvidencePreviewPanel, RCAAnalysis, and DevAgentConversationButton.
 *
 * @module useResizablePanel
 */

import {
	type MouseEvent as ReactMouseEvent,
	type RefObject,
	useCallback,
	useEffect,
	useRef,
	useState,
} from "react";
import { safeStorage, useDocumentDrag } from "./useDocumentDrag";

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
	resizeFrom?: "left" | "right";
}

interface ResizablePanelResult {
	/** Current panel width */
	width: number;
	/** Whether the panel is currently being resized */
	isResizing: boolean;
	/** Ref to attach to the resize handle element */
	resizeRef: RefObject<HTMLButtonElement | null>;
	/** Mouse down handler for the resize handle */
	startResize: (e: ReactMouseEvent) => void;
	/** Change the panel width by a signed number of pixels (clamped), e.g. for keyboard resizing */
	resizeBy: (deltaPx: number) => void;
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
 */
export function useResizablePanel(
	options: ResizablePanelOptions = {}
): ResizablePanelResult {
	const {
		minWidth = DEFAULT_MIN_WIDTH,
		maxWidth = DEFAULT_MAX_WIDTH,
		defaultWidth = DEFAULT_WIDTH,
		storageKey,
		resizeFrom = "left",
	} = options;

	const resizeRef = useRef<HTMLButtonElement>(null);

	// Initialize width from localStorage or default
	const [width, setWidthState] = useState<number>(() => {
		if (storageKey) {
			const saved = safeStorage.get(storageKey);
			if (saved) {
				const parsed = Number.parseInt(saved, 10);
				if (!Number.isNaN(parsed)) {
					return Math.min(Math.max(parsed, minWidth), maxWidth);
				}
			}
		}
		return defaultWidth;
	});

	const widthRef = useRef(width);
	widthRef.current = width;

	const [isResizing, setIsResizing] = useState(false);

	// Clamp width to constraints
	const clampWidth = useCallback(
		(w: number) => Math.min(Math.max(w, minWidth), maxWidth),
		[minWidth, maxWidth]
	);

	// Set width with clamping
	const updateWidth = useCallback(
		(newWidth: number) => {
			const clamped = clampWidth(newWidth);
			setWidthState(clamped);
			if (storageKey) {
				safeStorage.set(storageKey, clamped.toString());
			}
		},
		[clampWidth, storageKey]
	);

	const resizeBy = useCallback(
		(deltaPx: number) => {
			updateWidth(widthRef.current + deltaPx);
		},
		[updateWidth]
	);

	// Start resize handler
	const startResize = useCallback((e: ReactMouseEvent) => {
		e.preventDefault();
		setIsResizing(true);
	}, []);

	useDocumentDrag(
		isResizing,
		"ew-resize",
		(e) => {
			const newWidth =
				resizeFrom === "left" ? window.innerWidth - e.clientX : e.clientX;
			setWidthState(clampWidth(newWidth));
		},
		() => {
			setIsResizing(false);
			if (storageKey) {
				safeStorage.set(storageKey, widthRef.current.toString());
			}
		}
	);

	return {
		width,
		isResizing,
		resizeRef,
		startResize,
		resizeBy,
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
			if (e.key === "Escape") {
				onClose();
			}
		};

		document.addEventListener("keydown", handleKeyDown);
		return () => document.removeEventListener("keydown", handleKeyDown);
	}, [isOpen, onClose]);
}
