import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import { CACHE_STALE_TIME, createCDFQueryHook, useSDK } from "./index";

// Consumed via direct hook import; stubbed to supply mock Cognite SDK client in test.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

function wrapper(client: QueryClient) {
  return function Wrapper({ children }: { children: ReactNode }) {
    return <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  };
}

describe("utils/react", () => {
  it("useSDK returns cognite sdk", () => {
    const sdk = { instances: { list: vi.fn() } };
    vi.mocked(useCogniteSdk).mockReturnValue(sdk as never);
    const { result } = renderHook(() => useSDK());
    expect(result.current.sdk).toBe(sdk);
    expect(result.current.isLoading).toBe(false);
  });

  it("createCDFQueryHook fetches data when sdk is available", async () => {
    const sdk = { instances: { list: vi.fn() } };
    vi.mocked(useCogniteSdk).mockReturnValue(sdk as never);
    const queryFn = vi.fn().mockResolvedValue(["item"]);
    const useTestQuery = createCDFQueryHook({
      queryKey: ["test"],
      queryFn,
      staleTime: CACHE_STALE_TIME.SHORT,
      defaultValue: [],
    });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { result } = renderHook(() => useTestQuery(), { wrapper: wrapper(client) });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(queryFn).toHaveBeenCalledWith(sdk);
    expect(result.current.data).toEqual(["item"]);
  });

  it("createCDFQueryHook applies default value when query returns undefined", async () => {
    const sdk = { instances: { list: vi.fn() } };
    vi.mocked(useCogniteSdk).mockReturnValue(sdk as never);
    const useTestQuery = createCDFQueryHook<string[]>({
      queryKey: ["empty"],
      queryFn: async () => [],
      defaultValue: ["fallback"],
    });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { result } = renderHook(() => useTestQuery({ enabled: false }), {
      wrapper: wrapper(client),
    });
    expect(result.current.data).toEqual(["fallback"]);
  });

  it("createCDFQueryHook invokes onError callback when query fails", async () => {
    const sdk = { instances: { list: vi.fn() } };
    vi.mocked(useCogniteSdk).mockReturnValue(sdk as never);
    const onError = vi.fn();
    const useTestQuery = createCDFQueryHook({
      queryKey: ["err"],
      queryFn: async () => {
        throw new Error("boom");
      },
    });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { result } = renderHook(() => useTestQuery({ onError }), { wrapper: wrapper(client) });
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ message: "boom" }));
  });
});
