import { afterEach, describe, expect, it, vi } from "vitest";
import { cdfFetch, resetCdfRequestGate, withCdfThrottle } from "./cdf-request";

describe("cdf request throttling", () => {
	afterEach(() => {
		vi.clearAllTimers();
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

	it("caps a 3600 second Retry-After at 8000ms for cdfFetch", async () => {
		vi.useFakeTimers();
		const fetchMock = vi
			.fn()
			.mockResolvedValueOnce({
				status: 429,
				ok: false,
				headers: { get: () => "3600" },
			})
			.mockResolvedValueOnce({
				status: 200,
				ok: true,
				headers: { get: () => null },
			});
		vi.stubGlobal("fetch", fetchMock);

		const pending = cdfFetch("https://api.cognitedata.com/example");
		await vi.advanceTimersByTimeAsync(8_000);

		expect(fetchMock).toHaveBeenCalledTimes(2);
		await expect(pending).resolves.toMatchObject({ status: 200 });
	});

	it("caps a 3600 second Retry-After at 8000ms for withCdfThrottle", async () => {
		vi.useFakeTimers();
		const task = vi
			.fn()
			.mockRejectedValueOnce({
				status: 429,
				headers: { "Retry-After": "3600" },
			})
			.mockResolvedValueOnce("ok");

		const pending = withCdfThrottle(task);
		await vi.advanceTimersByTimeAsync(8_000);

		await expect(pending).resolves.toBe("ok");
		expect(task).toHaveBeenCalledTimes(2);
	});

	it("honours an HTTP-date Retry-After that is inside the cap", async () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
		const fetchMock = vi
			.fn()
			.mockResolvedValueOnce({
				status: 429,
				ok: false,
				headers: { get: () => "Thu, 01 Jan 2026 00:00:02 GMT" },
			})
			.mockResolvedValueOnce({
				status: 200,
				ok: true,
				headers: { get: () => null },
			});
		vi.stubGlobal("fetch", fetchMock);

		const pending = cdfFetch("https://api.cognitedata.com/example");
		await vi.advanceTimersByTimeAsync(1_999);
		expect(fetchMock).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(1);

		await expect(pending).resolves.toMatchObject({ status: 200 });
	});

	it("uses exponential backoff when Retry-After is not a delay", async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, "random").mockReturnValue(0);
		const fetchMock = vi
			.fn()
			.mockResolvedValueOnce({
				status: 429,
				ok: false,
				headers: { get: () => "not-a-date" },
			})
			.mockResolvedValueOnce({
				status: 200,
				ok: true,
				headers: { get: () => null },
			});
		vi.stubGlobal("fetch", fetchMock);

		const pending = cdfFetch("https://api.cognitedata.com/example");
		await vi.advanceTimersByTimeAsync(499);
		expect(fetchMock).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(1);

		await expect(pending).resolves.toMatchObject({ status: 200 });
	});

	it("reads a record-style Retry-After header on a throttled SDK call", async () => {
		vi.useFakeTimers();
		const task = vi
			.fn()
			.mockRejectedValueOnce({
				status: 429,
				headers: { "Retry-After": "1" },
			})
			.mockResolvedValueOnce("ok");

		const pending = withCdfThrottle(task);
		await vi.advanceTimersByTimeAsync(999);
		expect(task).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(1);

		await expect(pending).resolves.toBe("ok");
	});

	it("throws the last 429 when withCdfThrottle retries are exhausted", async () => {
		vi.useFakeTimers();
		const failure = { status: 429, headers: { "retry-after": "0" } };
		const task = vi.fn().mockRejectedValue(failure);

		const pending = withCdfThrottle(task);
		const assertion = expect(pending).rejects.toBe(failure);
		await vi.runAllTimersAsync();
		await assertion;
		expect(task).toHaveBeenCalledTimes(5);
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

	it("reads Retry-After from a Headers instance on a thrown SDK 429", async () => {
		vi.useFakeTimers();
		const task = vi
			.fn()
			.mockRejectedValueOnce({
				status: 429,
				headers: new Headers({ "retry-after": "1" }),
			})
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
