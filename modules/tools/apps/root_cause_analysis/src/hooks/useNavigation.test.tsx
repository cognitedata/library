import { renderHook } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { useNavigation } from "@/hooks/useNavigation";

describe(useNavigation.name, () => {
	it("throws when used outside NavigationProvider", () => {
		expect(() => renderHook(() => useNavigation())).toThrow(
			"useNavigation must be used within NavigationProvider"
		);
	});
});
