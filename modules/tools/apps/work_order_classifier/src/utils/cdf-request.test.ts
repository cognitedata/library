import { afterEach, describe, expect, it, vi } from "vitest";
import { cdfFetch, resetCdfRequestGate, withCdfThrottle } from "./cdf-request";

describe("cdf request throttling", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
		resetCdfRequestGate();
	});

	it("retries fetch on 429 using Retry-After, then returns the success response", async () => {
		vi.useFakeTimers();
		const fetchMock = vi
			.fn()
			.mockResolvedValueOnce({
				status: 429,
				ok: false,
				headers: { get: () => "1" },
			})
			.mockResolvedValueOnce({
				status: 200,
				ok: true,
				headers: { get: () => null },
			});
		vi.stubGlobal("fetch", fetchMock);

		const pending = cdfFetch("https://api.cognitedata.com/example");
		await vi.advanceTimersByTimeAsync(1000);
		const response = await pending;

		expect(response.status).toBe(200);
		expect(fetchMock).toHaveBeenCalledTimes(2);
	});

	it("stops after the retry bound and returns the last 429", async () => {
		vi.useFakeTimers();
		const fetchMock = vi.fn().mockResolvedValue({
			status: 429,
			ok: false,
			headers: { get: () => "0" },
		});
		vi.stubGlobal("fetch", fetchMock);

		const pending = cdfFetch("https://api.cognitedata.com/example");
		await vi.runAllTimersAsync();
		const response = await pending;

		expect(response.status).toBe(429);
		expect(fetchMock).toHaveBeenCalledTimes(5);
	});

	it("retries a thrown SDK 429 and then resolves", async () => {
		vi.useFakeTimers();
		const task = vi
			.fn()
			.mockRejectedValueOnce({ status: 429, headers: { "retry-after": "1" } })
			.mockResolvedValueOnce("ok");

		const pending = withCdfThrottle(task);
		await vi.advanceTimersByTimeAsync(1000);
		await expect(pending).resolves.toBe("ok");
		expect(task).toHaveBeenCalledTimes(2);
	});

	it("caps concurrent CDF calls", async () => {
		let active = 0;
		let peak = 0;
		const task = () =>
			withCdfThrottle(async () => {
				active += 1;
				peak = Math.max(peak, active);
				await Promise.resolve();
				active -= 1;
			});

		await Promise.all([task(), task(), task(), task(), task(), task()]);
		expect(peak).toBeLessThanOrEqual(4);
	});
});
