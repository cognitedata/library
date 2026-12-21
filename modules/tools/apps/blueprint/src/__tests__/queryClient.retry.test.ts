import { appQueryDefaultOptions, queryRetry } from "@/queryClientDefaults";
import { QueryClient } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

describe("queryRetry", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("skips 401/403, retries 429 up to 5 times, and other errors up to 3 times", () => {
    expect(queryRetry(0, { status: 401 })).toBe(false);
    expect(queryRetry(0, { code: 403 })).toBe(false);
    expect(queryRetry(4, { status: 429 })).toBe(true);
    expect(queryRetry(5, { status: 429 })).toBe(false);
    expect(queryRetry(2, { status: 500 })).toBe(true);
    expect(queryRetry(3, { status: 500 })).toBe(false);
  });

  it("resolves after 429 retries with QueryClient default options", async () => {
    let calls = 0;
    const queryFn = vi.fn(() =>
      ++calls <= 2 ? Promise.reject({ status: 429 }) : Promise.resolve("ok")
    );
    const client = new QueryClient({
      defaultOptions: {
        ...appQueryDefaultOptions,
        queries: { ...appQueryDefaultOptions.queries, retryDelay: () => 0 },
      },
    });
    const promise = client.fetchQuery({ queryKey: ["retry-429"], queryFn });
    await vi.runAllTimersAsync();
    expect(await promise).toBe("ok");
    expect(queryFn).toHaveBeenCalledTimes(3);
  });
});
