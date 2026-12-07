import type { RefObject } from "react";
import { useEffect } from "react";

/**
 * Invokes `onOutsideClick` when a `mousedown` event occurs outside `ref` while `active` is true.
 */
export function useOutsideClick(
	ref: RefObject<HTMLElement | null>,
	active: boolean,
	onOutsideClick: () => void
): void {
	useEffect(() => {
		if (!active) return;
		const handleClick = (e: MouseEvent) => {
			if (
				ref.current &&
				e.target instanceof Node &&
				!ref.current.contains(e.target)
			) {
				onOutsideClick();
			}
		};
		document.addEventListener("mousedown", handleClick);
		return () => document.removeEventListener("mousedown", handleClick);
	}, [ref, active, onOutsideClick]);
}
