import { appQueryDefaultOptions, queryRetry } from "@/queryClientDefaults";
import { QueryClient } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

function createTestQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      ...appQueryDefaultOptions,
      queries: {
        ...appQueryDefaultOptions.queries,
        retryDelay: () => 0,
      },
    },
  });
}

describe("queryRetry", () => {
  it("does not retry 401 auth errors", () => {
    expect(queryRetry(0, { status: 401 })).toBe(false);
  });

  it("does not retry 403 auth errors", () => {
    expect(queryRetry(0, { code: 403 })).toBe(false);
  });

  it("retries 429 up to 5 times", () => {
    expect(queryRetry(0, { status: 429 })).toBe(true);
    expect(queryRetry(4, { status: 429 })).toBe(true);
    expect(queryRetry(5, { status: 429 })).toBe(false);
  });

  it("retries other errors up to 3 times", () => {
    expect(queryRetry(0, { status: 500 })).toBe(true);
    expect(queryRetry(2, { status: 500 })).toBe(true);
    expect(queryRetry(3, { status: 500 })).toBe(false);
  });
});

describe("QueryClient default retry behavior", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("resolves after two 429 retries then success", async () => {
    let callCount = 0;
    const queryFn = vi.fn().mockImplementation(() => {
      callCount += 1;
      if (callCount <= 2) {
        return Promise.reject({ status: 429 });
      }
      return Promise.resolve("ok");
    });

    const client = createTestQueryClient();
    const resultPromise = client.fetchQuery({ queryKey: ["retry-429"], queryFn });
    await vi.runAllTimersAsync();
    const result = await resultPromise;

    expect(result).toBe("ok");
    expect(queryFn).toHaveBeenCalledTimes(3);
  });

  it("fails 401 without retrying", async () => {
    const queryFn = vi.fn().mockRejectedValue({ status: 401 });
    const client = createTestQueryClient();

    await expect(client.fetchQuery({ queryKey: ["no-retry-401"], queryFn })).rejects.toEqual({
      status: 401,
    });
    expect(queryFn).toHaveBeenCalledTimes(1);
  });

  it("fails 500 after 4 attempts (3 retries)", async () => {
    const queryFn = vi.fn().mockRejectedValue({ status: 500 });
    const client = createTestQueryClient();

    const resultPromise = client
      .fetchQuery({ queryKey: ["retry-500"], queryFn })
      .then(() => {
        throw new Error("expected fetchQuery to reject");
      })
      .catch((error) => error);
    await vi.runAllTimersAsync();
    const error = await resultPromise;

    expect(error).toEqual({ status: 500 });
    expect(queryFn).toHaveBeenCalledTimes(4);
  });
});
