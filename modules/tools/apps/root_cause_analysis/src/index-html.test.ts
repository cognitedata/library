import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";

describe("index.html viewport meta (C51)", () => {
	it("does not disable user zoom with user-scalable=no or maximum-scale", () => {
		const html = readFileSync(resolve(process.cwd(), "index.html"), "utf8");
		const viewportMatch = html.match(
			/<meta[^>]*name=["']viewport["'][^>]*content=["']([^"']+)["'][^>]*>/i
		);
		expect(viewportMatch).not.toBeNull();
		const content = viewportMatch?.[1] ?? "";
		expect(content).toContain("width=device-width");
		expect(content).toContain("initial-scale=1");
		expect(content).not.toMatch(/user-scalable\s*=\s*no/i);
		expect(content).not.toMatch(/maximum-scale/i);
	});
});
