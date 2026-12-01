import { useCallback, useEffect, useState } from "react";

const STORAGE_KEY = "work-order-classifier-theme";

function getInitialDark(): boolean {
	if (typeof window === "undefined") return false;
	const stored = localStorage.getItem(STORAGE_KEY);
	if (stored === "dark" || stored === "light") return stored === "dark";
	return window.matchMedia("(prefers-color-scheme: dark)").matches;
}

export function useDarkMode(): { isDark: boolean; toggle: () => void } {
	const [isDark, setIsDark] = useState(getInitialDark);

	useEffect(() => {
		const root = document.documentElement;
		if (isDark) {
			root.classList.add("dark");
			root.setAttribute("data-theme", "dark");
			localStorage.setItem(STORAGE_KEY, "dark");
		} else {
			root.classList.remove("dark");
			root.setAttribute("data-theme", "light");
			localStorage.setItem(STORAGE_KEY, "light");
		}
	}, [isDark]);

	const toggle = useCallback(() => {
		setIsDark((prev) => !prev);
	}, []);

	return { isDark, toggle };
}
