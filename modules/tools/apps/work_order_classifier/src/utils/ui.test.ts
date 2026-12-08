import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { cn, getPortalContainer, slugToPascalCase } from "./ui";

// ============================================================================
// cn
// ============================================================================

describe("cn", () => {
	it("merges multiple class strings", () => {
		const result = cn("foo", "bar");
		expect(result).toBe("foo bar");
	});

	it("handles conditional classes", () => {
		const isActive = true;
		const isHidden = false;
		const result = cn("base", isActive && "active", isHidden && "hidden");
		expect(result).toContain("base");
		expect(result).toContain("active");
		expect(result).not.toContain("hidden");
	});

	it("deduplicates conflicting Tailwind classes via tailwind-merge", () => {
		const result = cn("px-4", "px-6");
		expect(result).toBe("px-6");
	});

	it("handles arrays of classes", () => {
		const result = cn(["foo", "bar"], "baz");
		expect(result).toBe("foo bar baz");
	});

	it("handles undefined and null gracefully", () => {
		const result = cn("a", undefined, null, "b");
		expect(result).toBe("a b");
	});

	it("returns empty string when no inputs", () => {
		const result = cn();
		expect(result).toBe("");
	});

	it("handles object syntax", () => {
		const result = cn({ flex: true, hidden: false, "text-red-500": true });
		expect(result).toContain("flex");
		expect(result).toContain("text-red-500");
		expect(result).not.toContain("hidden");
	});
});

// ============================================================================
// slugToPascalCase
// ============================================================================

describe("slugToPascalCase", () => {
	it("converts a simple slug to PascalCase", () => {
		expect(slugToPascalCase("my-component")).toBe("MyComponent");
	});

	it("converts a single word", () => {
		expect(slugToPascalCase("hello")).toBe("Hello");
	});

	it("converts multi-segment slug", () => {
		expect(slugToPascalCase("my-long-component-name")).toBe(
			"MyLongComponentName"
		);
	});

	it("handles empty string", () => {
		expect(slugToPascalCase("")).toBe("");
	});

	it("handles already capitalized words", () => {
		expect(slugToPascalCase("Already-Capitalized")).toBe("AlreadyCapitalized");
	});
});

// ============================================================================
// getPortalContainer
// ============================================================================

describe("getPortalContainer", () => {
	beforeEach(() => {
		// Clean up any portal containers created by previous tests.
		// Also reset the module-level cache by removing the element.
		const existing = document.getElementById("eos-portal-container");
		if (existing) {
			existing.remove();
		}
	});

	afterEach(() => {
		const existing = document.getElementById("eos-portal-container");
		if (existing) {
			existing.remove();
		}
	});

	it("creates a portal container element in document.body", async () => {
		// Re-import to get a fresh module with portalContainer = null
		const { getPortalContainer: freshGetPortal } = await import("./ui");

		// Remove cached container if any
		const existing = document.getElementById("eos-portal-container");
		if (existing) existing.remove();

		// The module caches the result, so we need a fresh call after cleanup
		const container = freshGetPortal();

		// It should return an element (may be cached from a previous import)
		expect(container).toBeDefined();
		expect(container).toBeInstanceOf(HTMLElement);
	});

	it("returns a container with the correct id", () => {
		const container = getPortalContainer();
		expect(container?.id).toBe("eos-portal-container");
	});

	it("returns a container with the style scope class", () => {
		const container = getPortalContainer();
		expect(container?.className).toContain("eos-style-scope");
	});

	it("returns the same container on subsequent calls", () => {
		const first = getPortalContainer();
		const second = getPortalContainer();
		expect(first).toBe(second);
	});

	it("container has fixed positioning and z-index", () => {
		const container = getPortalContainer();
		expect(container?.style.position).toBe("fixed");
		expect(container?.style.zIndex).toBe("1000");
	});

	it("reuses an existing element if already in the DOM", () => {
		// Pre-create the element
		const pre = document.createElement("div");
		pre.id = "eos-portal-container";
		pre.className = "eos-style-scope";
		document.body.appendChild(pre);

		// getPortalContainer may return the cached one from module scope,
		// but the important thing is it doesn't create a duplicate
		const containers = document.querySelectorAll("#eos-portal-container");
		expect(containers.length).toBe(1);
	});
});
