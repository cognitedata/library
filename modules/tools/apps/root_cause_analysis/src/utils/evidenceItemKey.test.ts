import { describe, expect, it } from "vitest";

import { evidenceItemKey } from "@/utils/evidenceItemKey";

describe(evidenceItemKey.name, () => {
	it("joins space and externalId with a colon", () => {
		expect(evidenceItemKey("my-space", "ext-123")).toBe("my-space:ext-123");
	});

	it("preserves empty strings around the separator", () => {
		expect(evidenceItemKey("", "ext-123")).toBe(":ext-123");
		expect(evidenceItemKey("my-space", "")).toBe("my-space:");
	});
});
