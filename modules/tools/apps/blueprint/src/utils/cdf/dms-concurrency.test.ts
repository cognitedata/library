import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  deleteInstancesResilient,
  dmsRetryBackoffDelayMs,
  getHttpStatus,
  isRetryableDmsError,
  runWithPool,
  sleep,
  withDmsLeafRetry,
  withDmsRetry,
} from "./dms-concurrency";

describe("dms-concurrency", () => {
  describe("getHttpStatus", () => {
    it("returns undefined for nullish and non-objects", () => {
      expect(getHttpStatus(null)).toBeUndefined();
      expect(getHttpStatus(undefined)).toBeUndefined();
      expect(getHttpStatus("err")).toBeUndefined();
    });

    it("prefers status when present", () => {
      expect(getHttpStatus({ status: 503 })).toBe(503);
    });

    it("uses code in 400–599 when status missing", () => {
      expect(getHttpStatus({ code: 429 })).toBe(429);
      expect(getHttpStatus({ code: 599 })).toBe(599);
    });

    it("returns undefined when code outside HTTP client-error range", () => {
      expect(getHttpStatus({ code: 200 })).toBeUndefined();
      expect(getHttpStatus({ code: 399 })).toBeUndefined();
      expect(getHttpStatus({ code: 600 })).toBeUndefined();
    });
  });

  describe("isRetryableDmsError", () => {
    it("is true for retryable HTTP statuses", () => {
      expect(isRetryableDmsError({ status: 408 })).toBe(true);
      expect(isRetryableDmsError({ status: 429 })).toBe(true);
      expect(isRetryableDmsError({ status: 502 })).toBe(true);
      expect(isRetryableDmsError({ status: 503 })).toBe(true);
      expect(isRetryableDmsError({ status: 504 })).toBe(true);
    });

    it("is false for non-retryable statuses", () => {
      expect(isRetryableDmsError({ status: 400 })).toBe(false);
      expect(isRetryableDmsError({ status: 404 })).toBe(false);
    });

    it("matches CRUD rate messages", () => {
      expect(
        isRetryableDmsError({
          message: "You have exceeded Maximum rate of 10 crud requests per second",
        })
      ).toBe(true);
      expect(
        isRetryableDmsError({
          message: "Exceeded maximum rate — try again later",
        })
      ).toBe(true);
    });
  });

  describe("sleep", () => {
    it("resolves after delay", async () => {
      vi.useFakeTimers();
      try {
        const p = sleep(1000);
        await vi.advanceTimersByTimeAsync(1000);
        await expect(p).resolves.toBeUndefined();
      } finally {
        vi.useRealTimers();
      }
    });
  });

  describe("dmsRetryBackoffDelayMs", () => {
    afterEach(() => {
      vi.restoreAllMocks();
    });

    it("returns base delay when jitter is zero", () => {
      vi.spyOn(Math, "random").mockReturnValue(0);
      expect(dmsRetryBackoffDelayMs(1)).toBe(400);
      expect(dmsRetryBackoffDelayMs(2)).toBe(800);
      expect(dmsRetryBackoffDelayMs(3)).toBe(1600);
    });

    it("adds jitter up to the base delay before capping", () => {
      vi.spyOn(Math, "random").mockReturnValue(0.5);
      expect(dmsRetryBackoffDelayMs(1)).toBe(600);
      expect(dmsRetryBackoffDelayMs(2)).toBe(1200);
    });

    it("caps jittered delay at 8000ms", () => {
      vi.spyOn(Math, "random").mockReturnValue(1);
      expect(dmsRetryBackoffDelayMs(5)).toBe(8000);
      expect(dmsRetryBackoffDelayMs(6)).toBe(8000);
    });

    it("stays within jitter bounds and never exceeds 8000ms", () => {
      for (let attempt = 1; attempt <= 6; attempt += 1) {
        const baseDelayMs = 400 * 2 ** (attempt - 1);
        const maxBeforeCap = baseDelayMs * 2;
        const lowerBound = baseDelayMs > 8000 ? 8000 : baseDelayMs;
        const upperBound = Math.min(8000, maxBeforeCap);
        for (let i = 0; i < 20; i += 1) {
          const delayMs = dmsRetryBackoffDelayMs(attempt);
          expect(delayMs).toBeGreaterThanOrEqual(lowerBound);
          expect(delayMs).toBeLessThanOrEqual(upperBound);
        }
      }
    });
  });

  describe("withDmsRetry", () => {
    beforeEach(() => {
      vi.useFakeTimers();
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    it("returns on first success", async () => {
      const fn = vi.fn().mockResolvedValue("ok");
      await expect(withDmsRetry("lbl", fn)).resolves.toBe("ok");
      expect(fn).toHaveBeenCalledTimes(1);
    });

    it("does not retry non-retryable errors", async () => {
      const fn = vi.fn().mockRejectedValue({ status: 400 });
      const p = withDmsRetry("lbl", fn, 5);
      await expect(p).rejects.toEqual({ status: 400 });
      expect(fn).toHaveBeenCalledTimes(1);
    });

    it("retries retryable errors then succeeds", async () => {
      let n = 0;
      const fn = vi.fn().mockImplementation(async () => {
        n += 1;
        if (n < 3) {
          throw { status: 429 };
        }
        return "done";
      });
      const p = withDmsRetry("lbl", fn, 5);
      await vi.runAllTimersAsync();
      await expect(p).resolves.toBe("done");
      expect(fn).toHaveBeenCalledTimes(3);
    });

    it("throws after maxAttempts on persistent retryable error", async () => {
      const err = { status: 503 };
      const fn = vi.fn().mockRejectedValue(err);
      const p = withDmsRetry("lbl", fn, 2);
      const outcome = p.then(
        () => {
          throw new Error("expected rejection");
        },
        (e: unknown) => e
      );
      await vi.runAllTimersAsync();
      await expect(outcome).resolves.toEqual(err);
      expect(fn).toHaveBeenCalledTimes(2);
    });

    it("uses jittered backoff delays capped at 8000ms", async () => {
      vi.spyOn(Math, "random").mockReturnValue(0.25);
      let n = 0;
      const fn = vi.fn().mockImplementation(async () => {
        n += 1;
        if (n <= 2) {
          throw { status: 429 };
        }
        return "ok";
      });

      const p = withDmsRetry("lbl", fn, 5);
      expect(fn).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(500);
      expect(fn).toHaveBeenCalledTimes(2);

      await vi.advanceTimersByTimeAsync(1000);
      expect(fn).toHaveBeenCalledTimes(3);
      await expect(p).resolves.toBe("ok");
    });

    it("uses different jittered delays for concurrent retries", async () => {
      let randomCalls = 0;
      vi.spyOn(Math, "random").mockImplementation(() => {
        randomCalls += 1;
        return randomCalls === 1 ? 0 : 0.99;
      });

      const makeRetryingFn = () =>
        vi.fn().mockRejectedValueOnce({ status: 429 }).mockResolvedValue("ok");

      const fn1 = makeRetryingFn();
      const fn2 = makeRetryingFn();
      const p1 = withDmsRetry("a", fn1, 5);
      const p2 = withDmsRetry("b", fn2, 5);

      await vi.advanceTimersByTimeAsync(400);
      expect(fn1).toHaveBeenCalledTimes(2);
      expect(fn2).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(396);
      expect(fn2).toHaveBeenCalledTimes(2);
      await expect(Promise.all([p1, p2])).resolves.toEqual(["ok", "ok"]);
    });
  });

  describe("withDmsLeafRetry", () => {
    it("returns successful leaf call", async () => {
      const fn = vi.fn().mockResolvedValue(42);
      await expect(withDmsLeafRetry("leaf", fn)).resolves.toBe(42);
      expect(fn).toHaveBeenCalledTimes(1);
    });
  });

  describe("deleteInstancesResilient", () => {
    it("returns immediately for empty items", async () => {
      const deleteFn = vi.fn();
      await deleteInstancesResilient(deleteFn, []);
      expect(deleteFn).not.toHaveBeenCalled();
    });

    it("deletes small batches in one chunk", async () => {
      const deleteFn = vi.fn().mockResolvedValue({});
      const items = Array.from({ length: 5 }, (_, i) => ({ id: i }));
      await deleteInstancesResilient(deleteFn, items, { chunkSize: 100 });
      expect(deleteFn).toHaveBeenCalledTimes(1);
      expect(deleteFn).toHaveBeenCalledWith(items);
    });

    it("splits chunk on retryable error until per-item deletes succeed", async () => {
      vi.useFakeTimers();
      try {
        const deleteFn = vi.fn().mockImplementation(async (chunk: { id: number }[]) => {
          if (chunk.length > 1) {
            throw { status: 408 };
          }
        });
        const items = Array.from({ length: 4 }, (_, i) => ({ id: i }));
        const p = deleteInstancesResilient(deleteFn, items, { chunkSize: 4, poolSize: 1 });
        await vi.runAllTimersAsync();
        await p;
        expect(deleteFn.mock.calls.some((call) => call[0].length === 4)).toBe(true);
        const singleDeletes = deleteFn.mock.calls.filter((call) => call[0].length === 1);
        expect(singleDeletes).toHaveLength(4);
      } finally {
        vi.useRealTimers();
      }
    });

    it("throws non-retryable errors without splitting", async () => {
      const deleteFn = vi.fn().mockRejectedValue({ status: 400 });
      const items = [{ id: 1 }, { id: 2 }];
      await expect(
        deleteInstancesResilient(deleteFn, items, { chunkSize: 10, poolSize: 1 })
      ).rejects.toEqual({ status: 400 });
      expect(deleteFn).toHaveBeenCalledTimes(1);
    });

    it("rethrows single-item retryable error after retries exhausted", async () => {
      vi.useFakeTimers();
      try {
        const err = { status: 408 };
        const deleteFn = vi.fn().mockRejectedValue(err);
        const p = deleteInstancesResilient(deleteFn, [{ id: 1 }], {
          chunkSize: 10,
          poolSize: 1,
        });
        const outcome = p.then(
          () => {
            throw new Error("expected rejection");
          },
          (e: unknown) => e
        );
        await vi.runAllTimersAsync();
        await expect(outcome).resolves.toEqual(err);
        expect(deleteFn.mock.calls.length).toBeGreaterThan(1);
      } finally {
        vi.useRealTimers();
      }
    });
  });

  describe("runWithPool", () => {
    it("returns empty array for empty items", async () => {
      await expect(runWithPool([], 4, async () => 1)).resolves.toEqual([]);
    });

    it("preserves result order", async () => {
      const out = await runWithPool([10, 20, 30], 2, async (x, i) => x + i);
      expect(out).toEqual([10, 21, 32]);
    });

    it("uses at least pool size 1 when poolSize is 0", async () => {
      const out = await runWithPool([1, 2], 0, async (x) => x * 2);
      expect(out).toEqual([2, 4]);
    });

    it("caps workers at items length", async () => {
      let peak = 0;
      let active = 0;
      await runWithPool([1, 2, 3], 100, async () => {
        active += 1;
        peak = Math.max(peak, active);
        await sleep(0);
        active -= 1;
        return 1;
      });
      expect(peak).toBeLessThanOrEqual(3);
    });
  });
});
