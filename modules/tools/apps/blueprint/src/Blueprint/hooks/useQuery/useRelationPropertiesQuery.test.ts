import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

describe("useRelationPropertiesQuery", () => {
  const mockRetrieve = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  function setup(viewProperties: Record<string, unknown>) {
    mockRetrieve.mockResolvedValue({
      items: [{ properties: viewProperties }],
    });
    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.views.retrieve).mockImplementation(mockRetrieve);

    const hook = renderHookWithProviders(
      () => useRelationPropertiesQuery("test_space", "TestView", "1"),
      { mockClient }
    );
    return hook;
  }

  it("returns empty array when view has no properties", async () => {
    mockRetrieve.mockResolvedValue({ items: [{}] });
    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.views.retrieve).mockImplementation(mockRetrieve);

    const { result } = renderHookWithProviders(
      () => useRelationPropertiesQuery("test_space", "TestView", "1"),
      { mockClient }
    );

    await waitFor(() => {
      expect(result.current.isSuccess).toBe(true);
    });
    expect(result.current.data).toEqual([]);
  });

  it("categorizes scalar, direct, and reverse relation properties", async () => {
    const { result } = setup({
      name: { type: "text", name: "Name" },
      asset: {
        type: {
          type: "direct",
          source: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
        },
        name: "Asset",
      },
      workOrders: {
        connectionType: "multi_reverse_direct_relation",
        through: {
          source: { space: "work_space", externalId: "WorkOrder", version: "1" },
          identifier: "asset",
        },
        name: "Work Orders",
      },
    });

    await waitFor(() => {
      expect(result.current.data?.length).toBe(3);
    });

    const byId = Object.fromEntries((result.current.data ?? []).map((p) => [p.identifier, p]));

    expect(byId.name).toMatchObject({
      identifier: "name",
      dmDisplayName: "Name",
      category: "scalar",
    });
    expect(byId.asset).toMatchObject({
      identifier: "asset",
      dmDisplayName: "Asset",
      category: "direct_relation",
      targetView: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    });
    expect(byId.workOrders).toMatchObject({
      identifier: "workOrders",
      dmDisplayName: "Work Orders",
      category: "reverse_direct",
      reverseInfo: {
        space: "work_space",
        externalId: "WorkOrder",
        version: "1",
        property: "asset",
      },
    });
  });

  it("supports legacy direct and reverse property definitions", async () => {
    const { result } = setup({
      linkedAsset: {
        type: "direct",
        target: { space: "s1", externalId: "Asset", version: "2" },
      },
      linkedWork: {
        reverse: {
          space: "s2",
          externalId: "WorkOrder",
          version: "3",
          property: "equipment",
        },
      },
    });

    await waitFor(() => {
      expect(result.current.data?.length).toBe(2);
    });

    const byId = Object.fromEntries((result.current.data ?? []).map((p) => [p.identifier, p]));
    expect(byId.linkedAsset?.targetView).toEqual({
      space: "s1",
      externalId: "Asset",
      version: "2",
    });
    expect(byId.linkedWork?.reverseInfo).toEqual({
      space: "s2",
      externalId: "WorkOrder",
      version: "3",
      property: "equipment",
    });
  });

  it("reports an error, instead of caching no properties, when views.retrieve throws", async () => {
    mockRetrieve.mockRejectedValue(new Error("network"));
    const mockClient = createMockCogniteClient();
    vi.mocked(mockClient.views.retrieve).mockImplementation(mockRetrieve);

    const { result } = renderHookWithProviders(
      () => useRelationPropertiesQuery("test_space", "TestView", "1"),
      { mockClient }
    );

    await waitFor(
      () => {
        expect(result.current.isError).toBe(true);
      },
      { timeout: 4000 }
    );
    expect(result.current.data).toBeUndefined();
    // One retry before giving up.
    expect(mockRetrieve).toHaveBeenCalledTimes(2);
  });

  it("is disabled when space, externalId, or version is empty", () => {
    const mockClient = createMockCogniteClient();
    const { result } = renderHookWithProviders(
      () => useRelationPropertiesQuery("", "TestView", "1"),
      { mockClient }
    );

    expect(result.current.fetchStatus).toBe("idle");
    expect(mockRetrieve).not.toHaveBeenCalled();
  });
});
