/**
 * REGRESSION: DMS retry backoff must use full jitter and cap after jitter.
 *
 * History: Deterministic exponential backoff (`400 * 2^attempt`) caused thundering herd
 * when many clients hit 429 simultaneously. Jitter spreads retries in [base, 2×base).
 *
 * LOCK: dmsRetryBackoffDelayMs — jitter range and 8000ms post-jitter cap must not regress.
 */

import { dmsRetryBackoffDelayMs } from "@/utils/cdf/dms-concurrency";
import { afterEach, describe, expect, it, vi } from "vitest";

describe("dmsRetryBackoffDelayMs (regression)", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("never exceeds 8000ms even at maximum jitter for high attempts", () => {
    vi.spyOn(Math, "random").mockReturnValue(1);
    for (let attempt = 1; attempt <= 8; attempt += 1) {
      expect(dmsRetryBackoffDelayMs(attempt)).toBeLessThanOrEqual(8000);
    }
  });

  it("adds jitter in [base, 2×base) before the cap for typical attempts", () => {
    for (let attempt = 1; attempt <= 4; attempt += 1) {
      const baseDelayMs = 400 * 2 ** (attempt - 1);
      vi.spyOn(Math, "random").mockReturnValue(0);
      expect(dmsRetryBackoffDelayMs(attempt)).toBe(baseDelayMs);

      vi.spyOn(Math, "random").mockReturnValue(0.5);
      expect(dmsRetryBackoffDelayMs(attempt)).toBe(baseDelayMs * 1.5);

      vi.restoreAllMocks();
    }
  });

  it("produces different delays across random draws (non-deterministic jitter)", () => {
    const attempt = 1;
    const baseDelayMs = 400;
    const seen = new Set<number>();
    for (let i = 0; i < 30; i += 1) {
      const delayMs = dmsRetryBackoffDelayMs(attempt);
      expect(delayMs).toBeGreaterThanOrEqual(baseDelayMs);
      expect(delayMs).toBeLessThanOrEqual(baseDelayMs * 2);
      seen.add(delayMs);
    }
    expect(seen.size).toBeGreaterThan(1);
  });
});
