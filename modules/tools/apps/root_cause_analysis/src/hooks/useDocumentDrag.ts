import { useEffect, useRef } from "react";

export const safeStorage = {
	get(key: string): string | null {
		try {
			return localStorage.getItem(key);
		} catch {
			return null;
		}
	},
	set(key: string, value: string): void {
		try {
			localStorage.setItem(key, value);
		} catch {
			// localStorage not available
		}
	},
};

export function useDocumentDrag(
	active: boolean,
	cursor: string,
	onMove: (event: MouseEvent) => void,
	onEnd?: () => void
): void {
	const onMoveRef = useRef(onMove);
	const onEndRef = useRef(onEnd);
	onMoveRef.current = onMove;
	onEndRef.current = onEnd;

	useEffect(() => {
		if (!active) return;

		const handleMouseMove = (event: MouseEvent) => onMoveRef.current(event);
		const handleMouseUp = () => onEndRef.current?.();

		document.addEventListener("mousemove", handleMouseMove);
		document.addEventListener("mouseup", handleMouseUp);
		document.body.style.userSelect = "none";
		document.body.style.cursor = cursor;

		return () => {
			document.removeEventListener("mousemove", handleMouseMove);
			document.removeEventListener("mouseup", handleMouseUp);
			document.body.style.userSelect = "";
			document.body.style.cursor = "";
		};
	}, [active, cursor]);
}
