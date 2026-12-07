import { act, renderHook } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { useContext } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ColorRampThemeProvider } from "@/contexts/ColorRampThemeProvider";
import {
	ColorRampThemeProviderContext,
	type ColorRampThemeProviderDeps,
	useColorRampTheme,
} from "@/hooks/useColorRampTheme";
import { COLOR_RAMP_OPTIONS, type ColorRampId } from "@/lib/colorRampTheme";

describe("ColorRampThemeProvider", () => {
	let mockDeps: ColorRampThemeProviderDeps;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockDeps = {
			bootstrapColorRampTheme: vi.fn<() => ColorRampId>(() => "aurora"),
			applyColorRampToDocument: vi.fn(),
			persistColorRampId: vi.fn(),
		};
		wrapper = ({ children }) => (
			<ColorRampThemeProvider deps={mockDeps}>
				{children}
			</ColorRampThemeProvider>
		);
	});

	it("bootstraps initial color ramp id and exposes ramp options", () => {
		vi.mocked(mockDeps.bootstrapColorRampTheme).mockReturnValue("fjord");

		const { result } = renderHook(() => useColorRampTheme(), { wrapper });

		expect(mockDeps.bootstrapColorRampTheme).toHaveBeenCalledTimes(1);
		expect(result.current.colorRampId).toBe("fjord");
		expect(result.current.options).toEqual(COLOR_RAMP_OPTIONS);
	});

	it("updates state, applies to document, and persists when setColorRampId is called", () => {
		const { result } = renderHook(() => useColorRampTheme(), { wrapper });

		act(() => {
			result.current.setColorRampId("dusk");
		});

		expect(result.current.colorRampId).toBe("dusk");
		expect(mockDeps.applyColorRampToDocument).toHaveBeenCalledWith("dusk");
		expect(mockDeps.persistColorRampId).toHaveBeenCalledWith("dusk");
	});

	it("exposes injected dependencies through ColorRampThemeProviderContext", () => {
		const { result } = renderHook(
			() => useContext(ColorRampThemeProviderContext),
			{ wrapper }
		);

		expect(result.current.bootstrapColorRampTheme).toBe(
			mockDeps.bootstrapColorRampTheme
		);
		expect(result.current.applyColorRampToDocument).toBe(
			mockDeps.applyColorRampToDocument
		);
		expect(result.current.persistColorRampId).toBe(mockDeps.persistColorRampId);
	});

	it("throws when useColorRampTheme is used outside ColorRampThemeProvider", () => {
		expect(() => renderHook(() => useColorRampTheme())).toThrow(
			"useColorRampTheme must be used within ColorRampThemeProvider"
		);
	});
});
