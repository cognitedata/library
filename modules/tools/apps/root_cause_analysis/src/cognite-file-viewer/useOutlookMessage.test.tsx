import { renderHook, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { type ParsedOutlookMessage, parseOutlookMsg } from "./parseOutlookMsg";
import { useOutlookMessage } from "./useOutlookMessage";

// Isolates hook fetch/lifecycle tests from binary MSG parsing
vi.mock("./parseOutlookMsg", () => ({
	parseOutlookMsg: vi.fn(),
}));

const mockParseOutlookMsg = vi.mocked(parseOutlookMsg);

const SAMPLE_MESSAGE: ParsedOutlookMessage = {
	subject: "Pump Inspection",
	from: "Operator <operator@field.test>",
	to: "Engineer <engineer@office.test>",
	cc: "—",
	sentAt: "2026-07-21 10:00:00 UTC",
	attachmentNames: ["report.pdf"],
	bodyHtml: "<p>All good.</p>",
	bodyText: "All good.",
};

describe(useOutlookMessage.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it("fetches the .msg buffer and returns the parsed message", async () => {
		const buffer = new ArrayBuffer(16);
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			arrayBuffer: () => Promise.resolve(buffer),
		});
		vi.stubGlobal("fetch", mockFetch);
		mockParseOutlookMsg.mockReturnValue(SAMPLE_MESSAGE);

		const { result } = renderHook(() =>
			useOutlookMessage("https://cdf.test/email.msg")
		);

		expect(result.current).toEqual({ message: null, error: null });

		await waitFor(() => expect(result.current.message).toEqual(SAMPLE_MESSAGE));
		expect(result.current.error).toBeNull();
		expect(mockFetch).toHaveBeenCalledWith("https://cdf.test/email.msg");
		expect(mockParseOutlookMsg).toHaveBeenCalledWith(buffer);
	});

	it("returns an error on HTTP failure", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({ ok: false, status: 500 })
		);

		const { result } = renderHook(() =>
			useOutlookMessage("https://cdf.test/email.msg")
		);

		await waitFor(() => expect(result.current.error?.message).toBe("HTTP 500"));
		expect(result.current.message).toBeNull();
	});

	it("wraps non-Error rejections", async () => {
		vi.stubGlobal("fetch", vi.fn().mockRejectedValue("network failure"));

		const { result } = renderHook(() =>
			useOutlookMessage("https://cdf.test/email.msg")
		);

		await waitFor(() =>
			expect(result.current.error?.message).toBe("network failure")
		);
		expect(result.current.message).toBeNull();
	});
});
