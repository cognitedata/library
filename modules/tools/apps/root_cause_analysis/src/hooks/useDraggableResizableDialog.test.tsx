import { act, fireEvent, renderHook } from "@testing-library/react";
import type {
	KeyboardEvent as ReactKeyboardEvent,
	MouseEvent as ReactMouseEvent,
} from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	arrowKeyDelta,
	useDraggableResizableDialog,
} from "@/hooks/useDraggableResizableDialog";

function makeMouseEvent(clientX: number, clientY: number): ReactMouseEvent {
	const event: Partial<ReactMouseEvent> = {
		clientX,
		clientY,
		preventDefault: vi.fn(),
		stopPropagation: vi.fn(),
	};
	return event as ReactMouseEvent;
}

function makeKeyboardEvent(key: string): ReactKeyboardEvent {
	const event: Partial<ReactKeyboardEvent> = {
		key,
		preventDefault: vi.fn(),
	};
	return event as ReactKeyboardEvent;
}

describe(arrowKeyDelta.name, () => {
	it("returns 16px delta and prevents default for arrow keys", () => {
		const event = makeKeyboardEvent("ArrowRight");
		expect(arrowKeyDelta(event)).toEqual({ x: 16, y: 0 });
		expect(event.preventDefault).toHaveBeenCalledTimes(1);
	});

	it("returns null for non-arrow keys", () => {
		const event = makeKeyboardEvent("Enter");
		expect(arrowKeyDelta(event)).toBeNull();
		expect(event.preventDefault).not.toHaveBeenCalled();
	});
});

describe(useDraggableResizableDialog.name, () => {
	beforeEach(() => {
		vi.spyOn(document.documentElement, "clientWidth", "get").mockReturnValue(
			1600
		);
		vi.spyOn(document.documentElement, "clientHeight", "get").mockReturnValue(
			1000
		);
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("opens, closes, and nudges layout within viewport bounds", () => {
		const dialogRef = { current: null };
		const { result } = renderHook(() => useDraggableResizableDialog(dialogRef));

		expect(result.current.isOpen).toBe(false);

		act(() => {
			result.current.handleSetOpen(true);
		});
		expect(result.current.isOpen).toBe(true);

		const initialWidth = result.current.layout.width;
		act(() => {
			result.current.nudgeLayout({ width: 16 });
		});
		expect(result.current.layout.width).toBe(initialWidth + 16);

		act(() => {
			result.current.handleSetOpen(false);
		});
		expect(result.current.isOpen).toBe(false);
	});

	it("resizes via mouse drag and cleans up listeners on mouseup", () => {
		const dialogRef = { current: null };
		const { result } = renderHook(() => useDraggableResizableDialog(dialogRef));

		const initialWidth = result.current.layout.width;
		const initialHeight = result.current.layout.height;

		act(() => {
			result.current.startResize(makeMouseEvent(500, 500), "both");
		});
		expect(result.current.isResizing).toBe(true);
		expect(document.body.style.cursor).toBe("nwse-resize");

		act(() => {
			fireEvent.mouseMove(document, { clientX: 540, clientY: 530 });
		});
		expect(result.current.layout.width).toBe(initialWidth + 40);
		expect(result.current.layout.height).toBe(initialHeight + 30);

		act(() => {
			fireEvent.mouseUp(document);
		});
		expect(result.current.isResizing).toBe(false);
		expect(document.body.style.cursor).toBe("");
	});

	it("drags dialog position via mouse drag", () => {
		const div = document.createElement("div");
		vi.spyOn(div, "getBoundingClientRect").mockReturnValue({
			left: 200,
			top: 150,
			right: 900,
			bottom: 650,
			width: 700,
			height: 500,
			x: 200,
			y: 150,
			toJSON: () => ({}),
		});
		const dialogRef = { current: div };
		const { result } = renderHook(() => useDraggableResizableDialog(dialogRef));

		act(() => {
			result.current.startDrag(makeMouseEvent(250, 170));
		});
		expect(result.current.isDragging).toBe(true);
		expect(document.body.style.cursor).toBe("move");

		act(() => {
			fireEvent.mouseMove(document, { clientX: 350, clientY: 270 });
		});
		expect(result.current.layout.x).toBe(300);
		expect(result.current.layout.y).toBe(250);

		act(() => {
			fireEvent.mouseUp(document);
		});
		expect(result.current.isDragging).toBe(false);
	});
});
