import { renderHook } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import {
	InvestigationSessionKeyContext,
	useInvestigationSessionKey,
} from "@/hooks/useInvestigationSessionKey";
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

	it("uses useNavigation injected via InvestigationSessionKeyContext", () => {
		const useNavigation = vi.fn(
			() => ({ activeSessionKey: "injected-session" }) as NavigationContextType
		);
		const wrapper = ({ children }: { children: ReactNode }) =>
			createElement(
				InvestigationSessionKeyContext.Provider,
				{ value: { useNavigation } },
				children
			);

		const { result } = renderHook(() => useInvestigationSessionKey(), {
			wrapper,
		});

		expect(result.current).toBe("injected-session");
		expect(useNavigation).toHaveBeenCalledTimes(1);
	});
});
