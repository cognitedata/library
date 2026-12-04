/**
 * C13c: useComparisonTest parses "YYYY-MM-DD" as a local calendar date
 * (not UTC midnight via `new Date("YYYY-MM-DD")`), so local date getters
 * never shift a day across timezones (e.g. TZ=Europe/Oslo and TZ=UTC).
 */
import { describe, expect, it } from "vitest";
import { parseLocalCalendarDate } from "./useComparisonTest";

describe("C13c: parseLocalCalendarDate", () => {
	it("parses YYYY-MM-DD as local midnight in any timezone", () => {
		const date = parseLocalCalendarDate("2024-01-15");
		expect(date.getFullYear()).toBe(2024);
		expect(date.getMonth()).toBe(0);
		expect(date.getDate()).toBe(15);
		expect(date.getHours()).toBe(0);
		expect(date.getMinutes()).toBe(0);
		expect(date.getSeconds()).toBe(0);
		expect(date.getMilliseconds()).toBe(0);
		expect(date.getTime()).toBe(new Date(2024, 0, 15).getTime());
	});

	it("preserves year-boundary calendar dates without shifting backward", () => {
		const date = parseLocalCalendarDate("2024-01-01");
		expect(date.getFullYear()).toBe(2024);
		expect(date.getMonth()).toBe(0);
		expect(date.getDate()).toBe(1);
		expect(date.getHours()).toBe(0);
	});
});
