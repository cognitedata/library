import { useCallback, useEffect, useRef, useState } from "react";

import { useElementSize } from "./useElementSize";

const ZERO_PAN = { x: 0, y: 0 };

export interface ViewportOptions {
	zoom?: number;
	onZoomChange?: (zoom: number) => void;
	minZoom?: number;
	maxZoom?: number;
}

/** Get distance between two touch points. */
function getTouchDistance(t1: Touch, t2: Touch): number {
	const dx = t1.clientX - t2.clientX;
	const dy = t1.clientY - t2.clientY;
	return Math.hypot(dx, dy);
}

/** Get midpoint between two touch points. */
function getTouchCenter(t1: Touch, t2: Touch): { x: number; y: number } {
	return {
		x: (t1.clientX + t2.clientX) / 2,
		y: (t1.clientY + t2.clientY) / 2,
	};
}

export function useViewport(options: ViewportOptions) {
	const {
		zoom: controlledZoom,
		onZoomChange,
		minZoom = 0.25,
		maxZoom = 5,
	} = options;

	// -- Zoom state (controlled + uncontrolled) --
	const [internalZoom, setInternalZoom] = useState(1);
	const currentZoom = controlledZoom ?? internalZoom;

	const clampZoom = useCallback(
		(z: number) => Math.min(maxZoom, Math.max(minZoom, z)),
		[minZoom, maxZoom]
	);

	const handleZoomChange = useCallback(
		(newZoom: number) => {
			const clamped = clampZoom(newZoom);
			setInternalZoom(clamped);
			onZoomChange?.(clamped);
		},
		[onZoomChange, clampZoom]
	);

	// -- Pan state --
	const [currentPan, setCurrentPan] = useState(ZERO_PAN);
	const effectivePan = currentZoom <= 1 ? ZERO_PAN : currentPan;

	// -- Stable refs for DOM event handlers (synced after render) --
	const currentZoomRef = useRef(currentZoom);
	const currentPanRef = useRef(currentPan);
	const clampZoomRef = useRef(clampZoom);
	const handleZoomChangeRef = useRef(handleZoomChange);

	useEffect(() => {
		currentZoomRef.current = currentZoom;
		currentPanRef.current = currentPan;
		clampZoomRef.current = clampZoom;
		handleZoomChangeRef.current = handleZoomChange;
	}, [currentZoom, currentPan, clampZoom, handleZoomChange]);

	// -- Drag to pan (middle mouse button, when zoomed in) --
	const [isDragging, setIsDragging] = useState(false);
	const dragStart = useRef(ZERO_PAN);
	const panStart = useRef(ZERO_PAN);

	// -- Container dimensions --
	const { size: containerDims, ref: sizeRef } = useElementSize();
	const eventCleanupRef = useRef<(() => void) | null>(null);

	// -- Touch gesture state (stored in ref to avoid re-renders during gesture) --
	const touchStateRef = useRef<{
		initialDistance: number;
		initialZoom: number;
		initialPan: { x: number; y: number };
		initialCenter: { x: number; y: number };
		initialRect: DOMRect;
	} | null>(null);

	const viewportRef = useCallback(
		(node: HTMLDivElement | null) => {
			eventCleanupRef.current?.();
			eventCleanupRef.current = null;
			sizeRef(node);

			if (node) {
				// Ctrl/Cmd + wheel → zoom toward cursor
				const wheelHandler = (e: WheelEvent) => {
					if (e.ctrlKey || e.metaKey) {
						e.preventDefault();
						const oldZoom = currentZoomRef.current;
						const factor = e.deltaY > 0 ? 0.9 : 1.1;
						const newZoom = clampZoomRef.current(oldZoom * factor);
						if (newZoom === oldZoom) return;
						const rect = node.getBoundingClientRect();
						const cx = e.clientX - rect.left;
						const cy = e.clientY - rect.top;
						const pan = currentPanRef.current;
						const ratio = newZoom / oldZoom;
						const newPan = {
							x: cx - (cx - pan.x) * ratio,
							y: cy - (cy - pan.y) * ratio,
						};
						currentZoomRef.current = newZoom;
						currentPanRef.current = newPan;
						handleZoomChangeRef.current(newZoom);
						setCurrentPan(newPan);
						return;
					}

					// Wheel/trackpad scroll → pan when zoomed in
					if (currentZoomRef.current > 1) {
						e.preventDefault();
						const pan = currentPanRef.current;
						const newPan = {
							x: pan.x - e.deltaX,
							y: pan.y - e.deltaY,
						};
						currentPanRef.current = newPan;
						setCurrentPan(newPan);
					}
				};

				// Touch: pinch-to-zoom + two-finger pan
				const touchStartHandler = (e: TouchEvent) => {
					if (e.touches.length !== 2) return;
					e.preventDefault();
					const t1 = e.touches[0];
					const t2 = e.touches[1];
					touchStateRef.current = {
						initialDistance: getTouchDistance(t1, t2),
						initialZoom: currentZoomRef.current,
						initialPan: { ...currentPanRef.current },
						initialCenter: getTouchCenter(t1, t2),
						initialRect: node.getBoundingClientRect(),
					};
				};

				const touchMoveHandler = (e: TouchEvent) => {
					if (e.touches.length !== 2 || !touchStateRef.current) return;
					e.preventDefault();
					const t1 = e.touches[0];
					const t2 = e.touches[1];
					const {
						initialDistance,
						initialZoom,
						initialPan,
						initialCenter,
						initialRect,
					} = touchStateRef.current;

					const currentDistance = getTouchDistance(t1, t2);
					const scale = currentDistance / initialDistance;
					const newZoom = clampZoomRef.current(initialZoom * scale);
					handleZoomChangeRef.current(newZoom);

					const center = getTouchCenter(t1, t2);
					const cx = initialCenter.x - initialRect.left;
					const cy = initialCenter.y - initialRect.top;
					const ratio = newZoom / initialZoom;
					setCurrentPan({
						x: cx - (cx - initialPan.x) * ratio + (center.x - initialCenter.x),
						y: cy - (cy - initialPan.y) * ratio + (center.y - initialCenter.y),
					});
				};

				const touchEndHandler = () => {
					touchStateRef.current = null;
				};

				const mouseDownHandler = (e: MouseEvent) => {
					if (currentZoomRef.current <= 1) return;
					if (e.button !== 1) return; // middle-click only
					e.preventDefault();
					setIsDragging(true);
					dragStart.current = { x: e.clientX, y: e.clientY };
					panStart.current = currentPanRef.current;
				};

				node.addEventListener("wheel", wheelHandler, { passive: false });
				node.addEventListener("mousedown", mouseDownHandler);
				node.addEventListener("touchstart", touchStartHandler, {
					passive: false,
				});
				node.addEventListener("touchmove", touchMoveHandler, {
					passive: false,
				});
				node.addEventListener("touchend", touchEndHandler);
				node.addEventListener("touchcancel", touchEndHandler);

				eventCleanupRef.current = () => {
					node.removeEventListener("wheel", wheelHandler);
					node.removeEventListener("mousedown", mouseDownHandler);
					node.removeEventListener("touchstart", touchStartHandler);
					node.removeEventListener("touchmove", touchMoveHandler);
					node.removeEventListener("touchend", touchEndHandler);
					node.removeEventListener("touchcancel", touchEndHandler);
				};
			}
		},
		[sizeRef]
	);

	useEffect(() => {
		return () => {
			eventCleanupRef.current?.();
		};
	}, []);

	useEffect(() => {
		if (!isDragging) return;
		const handleMouseMove = (e: MouseEvent) => {
			setCurrentPan({
				x: panStart.current.x + (e.clientX - dragStart.current.x),
				y: panStart.current.y + (e.clientY - dragStart.current.y),
			});
		};
		const handleMouseUp = () => setIsDragging(false);
		window.addEventListener("mousemove", handleMouseMove);
		window.addEventListener("mouseup", handleMouseUp);
		return () => {
			window.removeEventListener("mousemove", handleMouseMove);
			window.removeEventListener("mouseup", handleMouseUp);
		};
	}, [isDragging]);

	const cursor = isDragging ? "grabbing" : currentZoom > 1 ? "grab" : "default";

	return {
		currentZoom,
		effectivePan,
		containerDims,
		viewportRef,
		cursor,
		handleZoomChange,
		handlePanChange: setCurrentPan,
	};
}

export function computeBaseWidth(
	fitMode: "width" | undefined,
	containerDims: { width: number; height: number }
): number | undefined {
	if (fitMode === "width" && containerDims.width > 0) {
		return containerDims.width;
	}
	return undefined;
}
