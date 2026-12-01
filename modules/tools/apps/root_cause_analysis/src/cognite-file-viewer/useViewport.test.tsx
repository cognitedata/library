import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { useViewport } from "./useViewport";

function Viewport({
	zoom,
	onPanChange,
}: {
	zoom: number;
	onPanChange: (offset: { x: number; y: number }) => void;
}) {
	const { viewportRef } = useViewport({ zoom, onPanChange });
	return <div ref={viewportRef} data-testid="viewport" />;
}

describe("useViewport middle-click pan", () => {
	it("pans by the drag distance when zoomed in and the middle button is pressed", () => {
		const onPanChange = vi.fn();
		render(<Viewport zoom={2} onPanChange={onPanChange} />);

		fireEvent.mouseDown(screen.getByTestId("viewport"), {
			button: 1,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });

		expect(onPanChange).toHaveBeenLastCalledWith({ x: 20, y: 15 });
	});

	it("ignores the left button and un-zoomed content", () => {
		const onPanChange = vi.fn();
		const { rerender } = render(
			<Viewport zoom={2} onPanChange={onPanChange} />
		);

		fireEvent.mouseDown(screen.getByTestId("viewport"), {
			button: 0,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });
		rerender(<Viewport zoom={1} onPanChange={onPanChange} />);
		fireEvent.mouseDown(screen.getByTestId("viewport"), {
			button: 1,
			clientX: 10,
			clientY: 10,
		});
		fireEvent.mouseMove(window, { clientX: 30, clientY: 25 });

		expect(onPanChange).not.toHaveBeenCalled();
	});
});
