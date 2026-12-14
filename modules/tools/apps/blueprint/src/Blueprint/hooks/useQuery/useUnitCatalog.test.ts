import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import * as appSdk from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useUnitCatalog } from "./useUnitCatalog";

function clientWithUnits(list: ReturnType<typeof vi.fn>): CogniteClient {
  return createMockCogniteClient({ units: { list } as unknown as CogniteClient["units"] });
}

const unit = (externalId: string, symbol: string) => ({ externalId, symbol });

describe("useUnitCatalog", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("maps unit externalId to symbol, following pages", async () => {
    const list = vi.fn().mockResolvedValue({
      items: [unit("pressure:psi", "psi")],
      next: vi.fn().mockResolvedValue({ items: [unit("temperature:deg_c", "°C")] }),
    });
    const client = clientWithUnits(list);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(() => useUnitCatalog(), { mockClient: client });

    expect(result.current.size).toBe(0);
    await waitFor(() => expect(result.current.get("temperature:deg_c")).toBe("°C"));
    expect(result.current.get("pressure:psi")).toBe("psi");
  });

  it("asks once for the whole session", async () => {
    const list = vi.fn().mockResolvedValue({ items: [unit("pressure:psi", "psi")] });
    const client = clientWithUnits(list);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    const queryClient = new QueryClient();

    const first = renderHookWithProviders(() => useUnitCatalog(), {
      mockClient: client,
      queryClient,
    });
    await waitFor(() => expect(first.result.current.size).toBe(1));
    first.unmount();

    const second = renderHookWithProviders(() => useUnitCatalog(), {
      mockClient: client,
      queryClient,
    });
    expect(second.result.current.get("pressure:psi")).toBe("psi");
    expect(list).toHaveBeenCalledTimes(1);
  });

  it("returns an empty map and does not throw when the catalog cannot be read", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const list = vi.fn().mockRejectedValue(new Error("403"));
    const client = clientWithUnits(list);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(() => useUnitCatalog(), { mockClient: client });

    await waitFor(() => expect(list).toHaveBeenCalled());
    expect(result.current.size).toBe(0);
  });
});
