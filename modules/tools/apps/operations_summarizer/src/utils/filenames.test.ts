import { describe, expect, it, vi } from "vitest";
import { generateFilename } from "./filenames";

describe("generateFilename", () => {
	it("with extension includes _to_ segment and extension", () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date("2024-06-15T12:34:56.789Z"));
		const name = generateFilename("ops", "2024-01-01", "2024-01-31", "pdf");
		expect(name).toBe("ops_2024-01-01_to_2024-01-31_2024-06-15T123456.pdf");
		vi.useRealTimers();
	});

	it("names two downloads in the same minute differently", () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date("2026-11-24T11:51:30Z"));
		const a = generateFilename("p", "2024-01-01", "2024-01-31", "md");
		vi.setSystemTime(new Date("2026-11-24T11:51:45Z"));
		const b = generateFilename("p", "2024-01-01", "2024-01-31", "md");
		vi.useRealTimers();
		expect(a).not.toBe(b);
	});

	it("without extension produces CDF-safe characters", () => {
		const name = generateFilename("ops", "2024-01-01", "2024-01-31");
		expect(name).toContain("ops");
		expect(name).toMatch(/2024-01-01/);
		expect(name).not.toContain(" ");
	});

	it("preserves local calendar date for local-midnight Date instances (C13a)", () => {
		const start = new Date(2024, 0, 1);
		const end = new Date(2024, 0, 3);
		const filename = generateFilename("operation_summary", start, end, "md");
		expect(filename).toMatch(
			/^operation_summary_2024-01-01_to_2024-01-03_.*\.md$/
		);
	});
});
