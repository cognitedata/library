import { useCallback, useEffect, useRef, useState } from "react";

export interface ElementSize {
	width: number;
	height: number;
}

/** Observes a DOM element's clientWidth/clientHeight via ResizeObserver. */
export function useElementSize(): {
	size: ElementSize;
	ref: (node: HTMLDivElement | null) => void;
} {
	const [size, setSize] = useState<ElementSize>({ width: 0, height: 0 });
	const observerRef = useRef<ResizeObserver | null>(null);

	const ref = useCallback((node: HTMLDivElement | null) => {
		observerRef.current?.disconnect();
		observerRef.current = null;

		if (node) {
			const measure = () => {
				const w = node.clientWidth;
				const h = node.clientHeight;
				setSize((prev) =>
					prev.width === w && prev.height === h ? prev : { width: w, height: h }
				);
			};
			const observer = new ResizeObserver(measure);
			observer.observe(node);
			measure();
			observerRef.current = observer;
		}
	}, []);

	useEffect(() => {
		return () => {
			observerRef.current?.disconnect();
			observerRef.current = null;
		};
	}, []);

	return { size, ref };
}
