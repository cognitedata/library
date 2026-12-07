import { fireEvent, render } from "@testing-library/react";
import { useRef } from "react";
import { describe, expect, it, vi } from "vitest";

import { useOutsideClick } from "./useOutsideClick";

function TestHarness({
	active,
	onOutsideClick,
}: {
	active: boolean;
	onOutsideClick: () => void;
}) {
	const ref = useRef<HTMLDivElement>(null);
	useOutsideClick(ref, active, onOutsideClick);

	return (
		<div>
			<div ref={ref} data-testid="inside">
				Inside
			</div>
			<div data-testid="outside">Outside</div>
		</div>
	);
}

describe(useOutsideClick.name, () => {
	it("calls onOutsideClick when mousedown occurs outside ref while active", () => {
		const onOutsideClick = vi.fn();
		const { getByTestId } = render(
			<TestHarness active={true} onOutsideClick={onOutsideClick} />
		);

		fireEvent.mouseDown(getByTestId("outside"));

		expect(onOutsideClick).toHaveBeenCalledTimes(1);
	});

	it("does not call onOutsideClick when mousedown occurs inside ref", () => {
		const onOutsideClick = vi.fn();
		const { getByTestId } = render(
			<TestHarness active={true} onOutsideClick={onOutsideClick} />
		);

		fireEvent.mouseDown(getByTestId("inside"));

		expect(onOutsideClick).not.toHaveBeenCalled();
	});

	it("does not call onOutsideClick when inactive", () => {
		const onOutsideClick = vi.fn();
		const { getByTestId } = render(
			<TestHarness active={false} onOutsideClick={onOutsideClick} />
		);

		fireEvent.mouseDown(getByTestId("outside"));

		expect(onOutsideClick).not.toHaveBeenCalled();
	});

	it("removes the document listener on unmount", () => {
		const onOutsideClick = vi.fn();
		const { unmount } = render(
			<TestHarness active={true} onOutsideClick={onOutsideClick} />
		);

		unmount();
		fireEvent.mouseDown(document.body);

		expect(onOutsideClick).not.toHaveBeenCalled();
	});
});
