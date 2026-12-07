import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { formatInvestigationCacheAge } from "@/utils/investigationCacheTime";

describe(formatInvestigationCacheAge.name, () => {
	const now = new Date("2026-12-07T12:00:00.000Z");

	beforeEach(() => {
		vi.useFakeTimers();
		vi.setSystemTime(now);
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	it("returns 'previously' for an invalid date string", () => {
		expect(formatInvestigationCacheAge("not-a-date")).toBe("previously");
	});

	it("returns 'just now' when elapsed time is under one minute", () => {
		expect(formatInvestigationCacheAge("2026-12-07T11:59:30.000Z")).toBe(
			"just now"
		);
	});

	it("returns minutes when elapsed time is between 1 and 59 minutes", () => {
		expect(formatInvestigationCacheAge("2026-12-07T11:45:00.000Z")).toBe(
			"15m ago"
		);
	});

	it("returns hours when elapsed time is between 1 and 47 hours", () => {
		expect(formatInvestigationCacheAge("2026-12-06T12:00:00.000Z")).toBe(
			"24h ago"
		);
		expect(formatInvestigationCacheAge("2026-12-05T13:00:00.000Z")).toBe(
			"47h ago"
		);
	});

	it("returns days when elapsed time is 48 hours or more", () => {
		expect(formatInvestigationCacheAge("2026-12-05T12:00:00.000Z")).toBe(
			"2d ago"
		);
	});
});
