import type { RuleGroup } from "@/Blueprint/typings";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useRuleViewKinds } from "./useRuleViewKinds";

const loadKinds = vi.hoisted(() => vi.fn());
vi.mock("@/utils/cdf/data-sources/catalog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/utils/cdf/data-sources/catalog")>()),
  loadRuleViewKindsWithStatus: loadKinds,
}));
vi.mock("@/utils/react", () => ({ useSDK: () => ({ sdk: {} }) }));

const groups = [
  {
    id: "g",
    name: "G",
    rules: [
      {
        id: "r",
        expression: "x > 1",
        propertyBinding: [
          {
            space: "cdf_cdm",
            view: "CogniteAsset",
            version: "v1",
            property: "x",
            extractor: "NAME",
          },
        ],
      },
    ],
  },
] as unknown as RuleGroup[];

describe("useRuleViewKinds", () => {
  beforeEach(() => loadKinds.mockReset());

  it("does not keep a partial answer: it reads again and then returns the kinds", async () => {
    loadKinds.mockResolvedValueOnce({ kinds: new Map(), complete: false });
    loadKinds.mockResolvedValue({
      kinds: new Map([["cdf_cdm:CogniteAsset/v1", "asset"]]),
      complete: true,
    });
    const client = new QueryClient({ defaultOptions: { queries: {} } });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useRuleViewKinds(groups), { wrapper });
    await waitFor(() => expect(result.current?.size).toBe(1), { timeout: 5000 });
    expect(loadKinds).toHaveBeenCalledTimes(2);
  });
});
