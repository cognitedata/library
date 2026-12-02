import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { useDarkMode } from "./useDarkMode";

const STORAGE_KEY = "work-order-classifier-theme";

describe("useDarkMode", () => {
	let addSpy: ReturnType<typeof vi.fn>;
	let removeSpy: ReturnType<typeof vi.fn>;
	let setAttributeSpy: ReturnType<typeof vi.fn>;

	beforeEach(() => {
		localStorage.clear();

		// Spy on classList and setAttribute on document.documentElement
		addSpy = vi.fn();
		removeSpy = vi.fn();
		setAttributeSpy = vi.fn();

		vi.spyOn(document.documentElement.classList, "add").mockImplementation(
			(...tokens: string[]) => {
				(addSpy as (...args: string[]) => void)(...tokens);
			}
		);
		vi.spyOn(document.documentElement.classList, "remove").mockImplementation(
			(...tokens: string[]) => {
				(removeSpy as (...args: string[]) => void)(...tokens);
			}
		);
		vi.spyOn(document.documentElement, "setAttribute").mockImplementation(
			(qualifiedName: string, value: string) => {
				(setAttributeSpy as (qualifiedName: string, value: string) => void)(
					qualifiedName,
					value
				);
			}
		);

		// Default: prefers-color-scheme is light
		Object.defineProperty(window, "matchMedia", {
			writable: true,
			value: vi.fn().mockImplementation((query: string) => ({
				matches: false,
				media: query,
				onchange: null,
				addListener: vi.fn(),
				removeListener: vi.fn(),
				addEventListener: vi.fn(),
				removeEventListener: vi.fn(),
				dispatchEvent: vi.fn(),
			})),
		});
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns isDark and toggle", () => {
		const { result } = renderHook(() => useDarkMode());

		expect(typeof result.current.isDark).toBe("boolean");
		expect(typeof result.current.toggle).toBe("function");
	});

	it("defaults to light mode when no localStorage and prefers-color-scheme is light", () => {
		const { result } = renderHook(() => useDarkMode());

		expect(result.current.isDark).toBe(false);
	});

	it("reads 'dark' from localStorage", () => {
		localStorage.setItem(STORAGE_KEY, "dark");
		const { result } = renderHook(() => useDarkMode());

		expect(result.current.isDark).toBe(true);
	});

	it("reads 'light' from localStorage", () => {
		localStorage.setItem(STORAGE_KEY, "light");
		const { result } = renderHook(() => useDarkMode());

		expect(result.current.isDark).toBe(false);
	});

	it("falls back to prefers-color-scheme when localStorage has unknown value", () => {
		localStorage.setItem(STORAGE_KEY, "invalid");

		// Set matchMedia to prefer dark
		Object.defineProperty(window, "matchMedia", {
			writable: true,
			value: vi.fn().mockImplementation((query: string) => ({
				matches: query === "(prefers-color-scheme: dark)",
				media: query,
				onchange: null,
				addListener: vi.fn(),
				removeListener: vi.fn(),
				addEventListener: vi.fn(),
				removeEventListener: vi.fn(),
				dispatchEvent: vi.fn(),
			})),
		});

		const { result } = renderHook(() => useDarkMode());
		expect(result.current.isDark).toBe(true);
	});

	it("toggle switches from light to dark", () => {
		const { result } = renderHook(() => useDarkMode());

		expect(result.current.isDark).toBe(false);

		act(() => {
			result.current.toggle();
		});

		expect(result.current.isDark).toBe(true);
	});

	it("toggle switches from dark to light", () => {
		localStorage.setItem(STORAGE_KEY, "dark");
		const { result } = renderHook(() => useDarkMode());

		expect(result.current.isDark).toBe(true);

		act(() => {
			result.current.toggle();
		});

		expect(result.current.isDark).toBe(false);
	});

	it("updates document.documentElement classList and data-theme when dark", () => {
		const { result } = renderHook(() => useDarkMode());

		act(() => {
			result.current.toggle();
		});

		expect(addSpy).toHaveBeenCalledWith("dark");
		expect(setAttributeSpy).toHaveBeenCalledWith("data-theme", "dark");
	});

	it("removes dark class and sets light data-theme when light", () => {
		localStorage.setItem(STORAGE_KEY, "dark");
		const { result } = renderHook(() => useDarkMode());

		act(() => {
			result.current.toggle();
		});

		expect(removeSpy).toHaveBeenCalledWith("dark");
		expect(setAttributeSpy).toHaveBeenCalledWith("data-theme", "light");
	});

	it("persists theme to localStorage on toggle", () => {
		const { result } = renderHook(() => useDarkMode());

		act(() => {
			result.current.toggle();
		});

		expect(localStorage.getItem(STORAGE_KEY)).toBe("dark");

		act(() => {
			result.current.toggle();
		});

		expect(localStorage.getItem(STORAGE_KEY)).toBe("light");
	});

	it("does not throw when localStorage access throws a SecurityError", () => {
		const securityError = new DOMException("denied", "SecurityError");
		vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
			throw securityError;
		});
		vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
			throw securityError;
		});
		const { result } = renderHook(() => useDarkMode());
		expect(result.current.isDark).toBe(false);
		act(() => {
			result.current.toggle();
		});
		expect(result.current.isDark).toBe(true);
	});

	it("toggle function is stable across re-renders", () => {
		const { result, rerender } = renderHook(() => useDarkMode());

		const toggleRef = result.current.toggle;
		rerender();
		expect(result.current.toggle).toBe(toggleRef);
	});
});
