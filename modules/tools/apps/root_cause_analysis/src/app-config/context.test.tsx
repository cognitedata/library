import { renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { AppConfigProvider, useAppConfig } from "./context";
import { getAppConfig } from "./load";

describe(useAppConfig.name, () => {
	it("returns the loaded config without a provider", () => {
		const { result } = renderHook(() => useAppConfig());

		expect(result.current).toBe(getAppConfig());
	});

	it("prefers the provider value", () => {
		const value = createMockAppConfig();
		const wrapper = ({ children }: { children: ReactNode }) => (
			<AppConfigProvider value={value}>{children}</AppConfigProvider>
		);

		const { result } = renderHook(() => useAppConfig(), { wrapper });

		expect(result.current).toBe(value);
	});
});
