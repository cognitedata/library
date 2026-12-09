import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { useViewport } from "./useViewport";

function Viewport({ zoom }: { zoom: number }) {
	const { viewportRef, effectivePan } = useViewport({ zoom });
	return (
		<div
			ref={viewportRef}
			data-testid="viewport"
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
