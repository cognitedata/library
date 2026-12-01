import { act, renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it } from "vitest";

import { NavigationProvider, useNavigation } from "./NavigationContext";

function createWrapper() {
	return function Wrapper({ children }: { children: ReactNode }) {
		return <NavigationProvider>{children}</NavigationProvider>;
	};
}

describe("NavigationContext", () => {
	it("default page is 'classifier'", () => {
		const { result } = renderHook(() => useNavigation(), {
			wrapper: createWrapper(),
		});

		expect(result.current.currentPage).toBe("classifier");
	});

	it("navigate changes currentPage to 'chat'", () => {
		const { result } = renderHook(() => useNavigation(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.navigate("chat");
		});

		expect(result.current.currentPage).toBe("chat");
	});

	it("navigate changes currentPage to 'configuration'", () => {
		const { result } = renderHook(() => useNavigation(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.navigate("configuration");
		});

		expect(result.current.currentPage).toBe("configuration");
	});

	it("multiple navigations update correctly", () => {
		const { result } = renderHook(() => useNavigation(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.navigate("chat");
		});
		expect(result.current.currentPage).toBe("chat");

		act(() => {
			result.current.navigate("configuration");
		});
		expect(result.current.currentPage).toBe("configuration");

		act(() => {
			result.current.navigate("classifier");
		});
		expect(result.current.currentPage).toBe("classifier");
	});

	it("useNavigation throws when used outside NavigationProvider", () => {
		expect(() => {
			renderHook(() => useNavigation());
		}).toThrow("useNavigation must be used within a NavigationProvider");
	});

	it("navigate function is stable across re-renders", () => {
		const { result, rerender } = renderHook(() => useNavigation(), {
			wrapper: createWrapper(),
		});

		const navigateRef = result.current.navigate;
		rerender();
		expect(result.current.navigate).toBe(navigateRef);
	});
});
