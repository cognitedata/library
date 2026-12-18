import { act, fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { useViewport } from "./useViewport";

function Viewport({
	zoom,
	onZoomChange,
}: {
	zoom?: number;
	onZoomChange?: (zoom: number) => void;
}) {
	const { viewportRef, currentZoom, effectivePan } = useViewport({
		zoom,
		onZoomChange,
	});
	return (
		<div
			ref={viewportRef}
			data-testid="viewport"
			data-zoom={String(currentZoom)}
			data-pan={`${effectivePan.x},${effectivePan.y}`}
		/>
	);
}

describe("useViewport middle-click pan", () => {
	it("pans by the drag distance when zoomed in and the middle button is pressed", () => {
		render(<Viewport zoom={2} />);

		const viewport = screen.getByTestId("viewport");
		fireEvent.mouseDown(viewport, {
			button: 1,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });

		expect(viewport).toHaveAttribute("data-pan", "20,15");
	});

	it("ignores the left button and un-zoomed content", () => {
		const { rerender } = render(<Viewport zoom={2} />);
		const viewport = screen.getByTestId("viewport");

		fireEvent.mouseDown(viewport, {
			button: 0,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });
		expect(viewport).toHaveAttribute("data-pan", "0,0");

		rerender(<Viewport zoom={1} />);
		fireEvent.mouseDown(viewport, {
			button: 1,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });

		expect(viewport).toHaveAttribute("data-pan", "0,0");
	});
});

describe("useViewport rapid wheel zoom", () => {
	it("accumulates zoom and pan across consecutive wheel events in the same frame", () => {
		const onZoomChange = vi.fn();
		render(<Viewport onZoomChange={onZoomChange} />);
		const viewport = screen.getByTestId("viewport");
		viewport.getBoundingClientRect = () =>
			({ left: 0, top: 0, width: 200, height: 200 }) as DOMRect;

		act(() => {
			viewport.dispatchEvent(
				createWheelEvent({
					ctrlKey: true,
					deltaY: -100,
					clientX: 100,
					clientY: 50,
				})
			);
			viewport.dispatchEvent(
				createWheelEvent({
					ctrlKey: true,
					deltaY: -100,
					clientX: 100,
					clientY: 50,
				})
			);
		});

		expect(onZoomChange).toHaveBeenCalledTimes(2);
		expect(onZoomChange.mock.calls[0][0]).toBeCloseTo(1.1);
		expect(onZoomChange.mock.calls[1][0]).toBeCloseTo(1.21);
		const [panX, panY] = (viewport.getAttribute("data-pan") ?? "0,0")
			.split(",")
			.map(Number);
		expect(panX).toBeCloseTo(-21);
		expect(panY).toBeCloseTo(-10.5);
	});
});

function createWheelEvent(init: {
	ctrlKey?: boolean;
	deltaX?: number;
	deltaY?: number;
	clientX?: number;
	clientY?: number;
}): Event {
	return Object.assign(
		new Event("wheel", { bubbles: true, cancelable: true }),
		init
	);
}
