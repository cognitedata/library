import * as relationQuery from "@/Blueprint/utils/relation-query";
import * as annotationLock from "@/ornate/shapes/file-url/cdf";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { useRelationCardQuery } from "./useRelationCardQuery";

describe("useRelationCardQuery", () => {
  const relationView = { space: "sp", externalId: "RelView", version: "v1" };

  beforeEach(() => {
    vi.clearAllMocks();
    vi.spyOn(annotationLock, "withAnnotationFetchLock").mockImplementation((fn) => fn());
  });

  it("is idle when relation view missing", () => {
    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", undefined, "assets"),
      { mockClient: createMockCogniteClient() }
    );
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("loads related instances via queryReverseRelations", async () => {
    const instances = [{ externalId: "rel-1" }];
    vi.spyOn(relationQuery, "queryReverseRelations").mockResolvedValue({
      instances,
      error: null,
    } as never);

    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", relationView, "assets", true),
      { mockClient: createMockCogniteClient() }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(relationQuery.queryReverseRelations).toHaveBeenCalled();
    expect(result.current.data).toEqual(instances);
  });

  it("surfaces relation query errors", async () => {
    vi.spyOn(relationQuery, "queryReverseRelations").mockResolvedValue({
      instances: [],
      error: { message: "relation failed" },
    } as never);

    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", relationView, "assets", true),
      { mockClient: createMockCogniteClient() }
    );

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(String(result.current.error?.message)).toContain("relation failed");
  });

  it("selects instances from cached array data", async () => {
    const instances = [{ externalId: "rel-array" }];
    vi.spyOn(relationQuery, "queryReverseRelations").mockResolvedValue(instances as never);

    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", relationView, "assets", true),
      { mockClient: createMockCogniteClient() }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual(instances);
  });

  it("is idle when relation link property is missing", () => {
    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", relationView, undefined, true),
      { mockClient: createMockCogniteClient() }
    );
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("is idle when query is disabled", () => {
    const { result } = renderHookWithProviders(
      () => useRelationCardQuery("cdf_cdm", "asset-1", relationView, "assets", false),
      { mockClient: createMockCogniteClient() }
    );
    expect(result.current.fetchStatus).toBe("idle");
  });
});
