import { describe, expect, it } from "vitest";
import { shouldRetryQuery } from "./main";

describe("shouldRetryQuery (C26)", () => {
	it.each([401, 403, 404])("does not retry HTTP %i errors", (status) => {
		const err = Object.assign(new Error(`HTTP ${status}`), { status });
		expect(shouldRetryQuery(0, err)).toBe(false);
		expect(shouldRetryQuery(1, err)).toBe(false);
	});

	it("retries 5xx errors up to 3 times", () => {
		const err = Object.assign(new Error("Server error"), { status: 500 });
		expect(shouldRetryQuery(0, err)).toBe(true);
		expect(shouldRetryQuery(1, err)).toBe(true);
		expect(shouldRetryQuery(2, err)).toBe(true);
		expect(shouldRetryQuery(3, err)).toBe(false);
	});

	it("retries network errors without an HTTP status up to 3 times", () => {
		const err = new Error("Network failure");
		expect(shouldRetryQuery(0, err)).toBe(true);
		expect(shouldRetryQuery(2, err)).toBe(true);
		expect(shouldRetryQuery(3, err)).toBe(false);
	});
});
