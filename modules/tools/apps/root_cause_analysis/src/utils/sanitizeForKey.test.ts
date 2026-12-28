import { describe, expect, it } from "vitest";

import { sanitizeForKey } from "@/utils/sanitizeForKey";

describe(sanitizeForKey.name, () => {
	it("preserves allowed key characters", () => {
		expect(sanitizeForKey("user@example.test_1-2.3")).toBe(
			"user@example.test_1-2.3"
		);
	});

	it("replaces runs of disallowed characters with a single underscore", () => {
		expect(sanitizeForKey("a/b:c   d?e")).toBe("a_b_c_d_e");
	});

	it("returns an empty string unchanged", () => {
		expect(sanitizeForKey("")).toBe("");
	});
});
