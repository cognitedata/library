import { fireEvent, renderHook } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useDocumentDrag } from "./useDocumentDrag";

describe(useDocumentDrag.name, () => {
	it("does not attach listeners or change body styles when inactive", () => {
		const onMove = vi.fn();
		const onEnd = vi.fn();

		renderHook(() => useDocumentDrag(false, "ew-resize", onMove, onEnd));

		fireEvent.mouseMove(document, { clientX: 100, clientY: 50 });
		fireEvent.mouseUp(document);

		expect(onMove).not.toHaveBeenCalled();
		expect(onEnd).not.toHaveBeenCalled();
		expect(document.body.style.cursor).toBe("");
		expect(document.body.style.userSelect).toBe("");
	});

	it("attaches listeners while active, reports mousemove events, and cleans up on end or deactivation", () => {
		const onMove = vi.fn();
		const onEnd = vi.fn();

		const { rerender, unmount } = renderHook(
			({ active }) => useDocumentDrag(active, "ew-resize", onMove, onEnd),
			{ initialProps: { active: true } }
		);

		expect(document.body.style.cursor).toBe("ew-resize");
		expect(document.body.style.userSelect).toBe("none");

		fireEvent.mouseMove(document, { clientX: 220, clientY: 80 });
		expect(onMove).toHaveBeenCalledTimes(1);
		expect(onMove.mock.calls[0][0].clientX).toBe(220);
		expect(onMove.mock.calls[0][0].clientY).toBe(80);

		fireEvent.mouseUp(document);
		expect(onEnd).toHaveBeenCalledTimes(1);

		rerender({ active: false });
		expect(document.body.style.cursor).toBe("");
		expect(document.body.style.userSelect).toBe("");

		fireEvent.mouseMove(document, { clientX: 300, clientY: 90 });
		expect(onMove).toHaveBeenCalledTimes(1);

		unmount();
	});
});
