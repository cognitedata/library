import { useCallback, useEffect, useState } from "react";

const STORAGE_KEY = "work-order-classifier-theme";

function getInitialDark(): boolean {
	if (typeof window === "undefined") return false;
	try {
		const stored = localStorage.getItem(STORAGE_KEY);
		if (stored === "dark" || stored === "light") return stored === "dark";
	} catch {
		// Storage can be blocked (e.g. SecurityError in sandboxed iframes); fall back to the OS preference.
	}
	return window.matchMedia("(prefers-color-scheme: dark)").matches;
}

export function useDarkMode(): { isDark: boolean; toggle: () => void } {
	const [isDark, setIsDark] = useState(getInitialDark);

	useEffect(() => {
		const root = document.documentElement;
		if (isDark) {
			root.classList.add("dark");
			root.setAttribute("data-theme", "dark");
		} else {
			root.classList.remove("dark");
			root.setAttribute("data-theme", "light");
		}
		try {
			localStorage.setItem(STORAGE_KEY, isDark ? "dark" : "light");
		} catch {
			// Persisting the theme is best-effort.
		}
	}, [isDark]);

	const toggle = useCallback(() => {
		setIsDark((prev) => !prev);
	}, []);

	return { isDark, toggle };
}
