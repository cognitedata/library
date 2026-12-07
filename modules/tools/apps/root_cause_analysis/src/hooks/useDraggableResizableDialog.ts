import {
	type KeyboardEvent as ReactKeyboardEvent,
	type MouseEvent as ReactMouseEvent,
	type RefObject,
	useCallback,
	useEffect,
	useRef,
	useState,
} from "react";

const VIEWPORT_MARGIN = 16;
const MIN_WIDTH = 480;
const MIN_HEIGHT = 320;
const PREFERRED_WIDTH = 1100;
const PREFERRED_HEIGHT = 640;
/** Pixels the dialog moves or resizes per arrow-key press. */
const KEY_STEP_PX = 16;

export interface DialogLayout {
	x: number;
	y: number;
	width: number;
	height: number;
}

interface ViewportBounds {
	width: number;
	height: number;
}

export type ResizeMode = "both" | "width" | "height";

export interface LayoutChange {
	x?: number;
	y?: number;
	width?: number;
	height?: number;
}

const ARROW_DIRECTIONS: Record<string, { x: number; y: number }> = {
	ArrowLeft: { x: -1, y: 0 },
	ArrowRight: { x: 1, y: 0 },
	ArrowUp: { x: 0, y: -1 },
	ArrowDown: { x: 0, y: 1 },
};

/** Pixel change for an arrow key press, or null for any other key. Stops the page from scrolling. */
export function arrowKeyDelta(
	event: ReactKeyboardEvent
): { x: number; y: number } | null {
	const direction = ARROW_DIRECTIONS[event.key];
	if (!direction) {
		return null;
	}
	event.preventDefault();
	return { x: direction.x * KEY_STEP_PX, y: direction.y * KEY_STEP_PX };
}

function clamp(value: number, min: number, max: number): number {
	return Math.min(Math.max(value, min), max);
}

function getViewportBounds(): ViewportBounds {
	if (typeof document === "undefined") {
		return { width: PREFERRED_WIDTH, height: PREFERRED_HEIGHT };
	}

	return {
		width: document.documentElement.clientWidth,
		height: document.documentElement.clientHeight,
	};
}

function getViewportLimits(): ViewportBounds {
	const bounds = getViewportBounds();
	return {
		width: Math.max(MIN_WIDTH, bounds.width - VIEWPORT_MARGIN * 2),
		height: Math.max(MIN_HEIGHT, bounds.height - VIEWPORT_MARGIN * 2),
	};
}

function clampLayout(layout: DialogLayout): DialogLayout {
	const { width: maxWidth, height: maxHeight } = getViewportLimits();
	const width = clamp(layout.width, MIN_WIDTH, maxWidth);
	const height = clamp(layout.height, MIN_HEIGHT, maxHeight);
	const bounds = getViewportBounds();
	const x = clamp(
		layout.x,
		VIEWPORT_MARGIN,
		bounds.width - width - VIEWPORT_MARGIN
	);
	const y = clamp(
		layout.y,
		VIEWPORT_MARGIN,
		bounds.height - height - VIEWPORT_MARGIN
	);

	return { x, y, width, height };
}

function getDefaultDialogLayout(): DialogLayout {
	const { width: maxWidth, height: maxHeight } = getViewportLimits();
	const width = Math.min(PREFERRED_WIDTH, Math.round(maxWidth * 0.7));
	const height = Math.min(PREFERRED_HEIGHT, Math.round(maxHeight * 0.65));
	const bounds = getViewportBounds();

	return clampLayout({
		x: VIEWPORT_MARGIN + (bounds.width - width) / 2,
		y: VIEWPORT_MARGIN + (bounds.height - height) / 2,
		width,
		height,
	});
}

export function useDraggableResizableDialog(
	dialogRef: RefObject<HTMLDivElement | null>
) {
	const [layout, setLayout] = useState<DialogLayout>(getDefaultDialogLayout);
	const [isResizing, setIsResizing] = useState(false);
	const [isDragging, setIsDragging] = useState(false);
	const [isOpen, setIsOpen] = useState(false);
	const resizeModeRef = useRef<ResizeMode>("both");
	const interactionOriginRef = useRef({
		pointerX: 0,
		pointerY: 0,
		layout: getDefaultDialogLayout(),
		dragOffsetX: 0,
		dragOffsetY: 0,
	});

	const handleSetOpen = useCallback((open: boolean = true) => {
		if (open) {
			setLayout(getDefaultDialogLayout());
		}
		setIsOpen(open);
	}, []);

	const startResize = useCallback(
		(event: ReactMouseEvent, mode: ResizeMode = "both") => {
			event.preventDefault();
			event.stopPropagation();
			resizeModeRef.current = mode;
			interactionOriginRef.current = {
				pointerX: event.clientX,
				pointerY: event.clientY,
				layout,
				dragOffsetX: 0,
				dragOffsetY: 0,
			};
			setIsResizing(true);
		},
		[layout]
	);

	const nudgeLayout = useCallback((change: LayoutChange) => {
		setLayout((current) =>
			clampLayout({
				x: current.x + (change.x ?? 0),
				y: current.y + (change.y ?? 0),
				width: current.width + (change.width ?? 0),
				height: current.height + (change.height ?? 0),
			})
		);
	}, []);

	const startDrag = useCallback(
		(event: ReactMouseEvent) => {
			const rect = dialogRef.current?.getBoundingClientRect();
			if (!rect) {
				return;
			}

			event.preventDefault();
			interactionOriginRef.current = {
				pointerX: event.clientX,
				pointerY: event.clientY,
				layout,
				dragOffsetX: event.clientX - rect.left,
				dragOffsetY: event.clientY - rect.top,
			};
			setIsDragging(true);
		},
		[dialogRef, layout]
	);

	useEffect(() => {
		if (!isResizing && !isDragging) {
			return;
		}

		const handleMouseMove = (event: MouseEvent) => {
			const origin = interactionOriginRef.current;
			const deltaX = event.clientX - origin.pointerX;
			const deltaY = event.clientY - origin.pointerY;

			if (isResizing) {
				const mode = resizeModeRef.current;
				setLayout(
					clampLayout({
						...origin.layout,
						width:
							mode === "height"
								? origin.layout.width
								: origin.layout.width + deltaX,
						height:
							mode === "width"
								? origin.layout.height
								: origin.layout.height + deltaY,
					})
				);
				return;
			}

			setLayout(
				clampLayout({
					...origin.layout,
					x: event.clientX - origin.dragOffsetX,
					y: event.clientY - origin.dragOffsetY,
				})
			);
		};

		const handleMouseUp = () => {
			setIsResizing(false);
			setIsDragging(false);
		};

		document.addEventListener("mousemove", handleMouseMove);
		document.addEventListener("mouseup", handleMouseUp);
		document.body.style.userSelect = "none";
		document.body.style.cursor =
			isResizing && resizeModeRef.current === "width"
				? "ew-resize"
				: isResizing && resizeModeRef.current === "height"
					? "ns-resize"
					: isResizing
						? "nwse-resize"
						: "move";

		return () => {
			document.removeEventListener("mousemove", handleMouseMove);
			document.removeEventListener("mouseup", handleMouseUp);
			document.body.style.userSelect = "";
			document.body.style.cursor = "";
		};
	}, [isDragging, isResizing]);

	return {
		layout,
		handleSetOpen,
		isOpen,
		startResize,
		startDrag,
		nudgeLayout,
		isResizing,
		isDragging,
	};
}
