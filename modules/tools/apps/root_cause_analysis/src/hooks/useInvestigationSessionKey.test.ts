import { renderHook } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it } from "vitest";

import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import {
	NavigationContext,
	type NavigationContextType,
} from "@/hooks/useNavigation";

function createWrapper(activeSessionKey: string | null) {
	const value = { activeSessionKey } as NavigationContextType;
	return function Wrapper({ children }: { children: ReactNode }) {
		return createElement(NavigationContext.Provider, { value }, children);
	};
}

describe(useInvestigationSessionKey.name, () => {
	it("returns the activeSessionKey from NavigationContext", () => {
		const { result } = renderHook(() => useInvestigationSessionKey(), {
			wrapper: createWrapper("session-42"),
		});

		expect(result.current).toBe("session-42");
	});

	it("returns null when no session is active", () => {
		const { result } = renderHook(() => useInvestigationSessionKey(), {
			wrapper: createWrapper(null),
		});

		expect(result.current).toBeNull();
	});
});
