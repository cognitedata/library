import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useViewPropertiesQuery } from "./useViewPropertiesQuery";

describe("useViewPropertiesQuery", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns disabled query when space, externalId, or version is empty", () => {
    const client = createMockCogniteClient();
    const { result } = renderHookWithProviders(() => useViewPropertiesQuery("", "ext", "v1"), {
      mockClient: client,
    });
    expect(result.current.fetchStatus).toBe("idle");
    expect(result.current.isFetching).toBe(false);
  });

  it("returns disabled query when version is empty", () => {
    const client = createMockCogniteClient();
    const { result } = renderHookWithProviders(() => useViewPropertiesQuery("sp", "MyView", ""), {
      mockClient: client,
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("maps view properties and sorts by identifier", async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          properties: {
            zprop: { name: "Zeta" },
            aprop: { name: "Alpha" },
          },
        },
      ],
    });
    const client = createMockCogniteClient({
      views: { retrieve } as unknown as typeof client.views,
    });

    const { result } = renderHookWithProviders(
      () => useViewPropertiesQuery("my-space", "MyView", "v1"),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(retrieve).toHaveBeenCalled();
    const data = result.current.data ?? [];
    expect(data.map((o) => o.identifier)).toEqual(["aprop", "zprop"]);
    expect(data.find((o) => o.identifier === "aprop")?.dmDisplayName).toBe("Alpha");
  });

  it("returns empty array when view item has no properties", async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [{ space: "s", externalId: "v", version: "1" }],
    });
    const client = createMockCogniteClient({
      views: { retrieve } as unknown as typeof client.views,
    });

    const { result } = renderHookWithProviders(
      () => useViewPropertiesQuery("my-space", "MyView", "v1"),
      { mockClient: client }
    );

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(result.current.data).toEqual([]);
  });

  it("handles properties with null, non-string and empty name values", async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          properties: {
            nullDef: null,
            numName: { name: 42 },
            emptyName: { name: "   " },
            goodName: { name: " Alpha " },
          },
        },
      ],
    });
    const client = createMockCogniteClient({
      views: { retrieve } as unknown as typeof client.views,
    });

    const { result } = renderHookWithProviders(() => useViewPropertiesQuery("sp", "V", "1"), {
      mockClient: client,
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    const data = result.current.data ?? [];
    expect(data.find((o) => o.identifier === "nullDef")?.dmDisplayName).toBeUndefined();
    expect(data.find((o) => o.identifier === "numName")?.dmDisplayName).toBeUndefined();
    expect(data.find((o) => o.identifier === "emptyName")?.dmDisplayName).toBeUndefined();
    expect(data.find((o) => o.identifier === "goodName")?.dmDisplayName).toBe("Alpha");
  });

  it("returns empty array when views.retrieve rejects", async () => {
    const retrieve = vi.fn().mockRejectedValue(new Error("network"));
    const client = createMockCogniteClient({
      views: { retrieve } as unknown as typeof client.views,
    });

    const { result } = renderHookWithProviders(() => useViewPropertiesQuery("s", "v", "1"), {
      mockClient: client,
    });

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });

    expect(result.current.data).toEqual([]);
  });
});
