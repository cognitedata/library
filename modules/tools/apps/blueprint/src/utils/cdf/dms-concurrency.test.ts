import { afterEach, describe, expect, it, vi } from "vitest";
import {
  dmsRetryBackoffDelayMs,
  getHttpStatus,
  isRetryableDmsError,
  runWithPool,
  withDmsRetry,
} from "./dms-concurrency";

describe("dms-concurrency", () => {
  afterEach(() => vi.restoreAllMocks());

  it("extracts HTTP status and classifies retryable DMS errors", () => {
    expect(getHttpStatus(null)).toBeUndefined();
    expect(getHttpStatus({ status: 503 })).toBe(503);
    expect(getHttpStatus({ code: 429 })).toBe(429);
    expect(getHttpStatus({ code: 200 })).toBeUndefined();

    expect(isRetryableDmsError({ status: 429 })).toBe(true);
    expect(isRetryableDmsError({ status: 503 })).toBe(true);
    expect(isRetryableDmsError({ status: 400 })).toBe(false);
    expect(isRetryableDmsError({ message: "Exceeded maximum rate — try again later" })).toBe(true);
  });

  it("computes exponential backoff with jitter", () => {
    vi.spyOn(Math, "random").mockReturnValue(0);
    expect(dmsRetryBackoffDelayMs(1)).toBe(400);
    expect(dmsRetryBackoffDelayMs(2)).toBe(800);
    expect(dmsRetryBackoffDelayMs(3)).toBe(1600);
  });

  it("retries transient errors in withDmsRetry and bounds concurrency in runWithPool", async () => {
    let attempts = 0;
    const res = await withDmsRetry("test", async () => {
      attempts += 1;
      if (attempts < 2) throw { status: 429 };
      return "ok";
    });
    expect(res).toBe("ok");
    expect(attempts).toBe(2);

    let active = 0;
    let maxActive = 0;
    const out = await runWithPool([1, 2, 3, 4], 2, async (n) => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await Promise.resolve();
      active -= 1;
      return n * 2;
    });
    expect(out).toEqual([2, 4, 6, 8]);
    expect(maxActive).toBeLessThanOrEqual(2);
  });
});
