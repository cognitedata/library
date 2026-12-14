import { describe, expect, it, vi } from "vitest";

import { importWithRetry, lazyWithRetry } from "./lazyWithRetry";

describe("importWithRetry", () => {
  it("resolves immediately when the import succeeds on the first attempt", async () => {
    const importFn = vi.fn().mockResolvedValue("ok");

    const result = await importWithRetry(importFn, { retries: 3, baseDelayMs: 1 });

    expect(result).toBe("ok");
    expect(importFn).toHaveBeenCalledTimes(1);
  });

  it("retries a fresh import() call on each failure, up to the configured count", async () => {
    const error = new Error("stalled chunk");
    const importFn = vi.fn().mockRejectedValue(error);

    await expect(importWithRetry(importFn, { retries: 3, baseDelayMs: 1 })).rejects.toBe(error);

    // 1 initial attempt + 3 retries = 4 total calls, each a fresh network request.
    expect(importFn).toHaveBeenCalledTimes(4);
  });

  it("succeeds if a later retry attempt resolves", async () => {
    const importFn = vi
      .fn()
      .mockRejectedValueOnce(new Error("first stall"))
      .mockRejectedValueOnce(new Error("second stall"))
      .mockResolvedValueOnce("recovered");

    const result = await importWithRetry(importFn, { retries: 3, baseDelayMs: 1 });

    expect(result).toBe("recovered");
    expect(importFn).toHaveBeenCalledTimes(3);
  });

  it("does not retry at all when retries is 0", async () => {
    const error = new Error("stalled chunk");
    const importFn = vi.fn().mockRejectedValue(error);

    await expect(importWithRetry(importFn, { retries: 0, baseDelayMs: 1 })).rejects.toBe(error);
    expect(importFn).toHaveBeenCalledTimes(1);
  });
});

describe("lazyWithRetry", () => {
  it("returns a value usable as a React.lazy component", () => {
    const importFn = vi.fn().mockResolvedValue({ default: () => null });

    const LazyComponent = lazyWithRetry(importFn);

    expect(LazyComponent).toBeDefined();
    expect(typeof LazyComponent).toBe("object");
    // React.lazy doesn't invoke the loader until the component suspends during render;
    // confirm we haven't eagerly called it.
    expect(importFn).not.toHaveBeenCalled();
  });
});
