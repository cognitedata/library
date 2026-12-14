import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useActivityFeedQuery } from "./useActivityFeedQuery";

describe("useActivityFeedQuery", () => {
  it("is idle when disabled", () => {
    const { result } = renderHookWithProviders(() => useActivityFeedQuery(["bp-1"], false), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("is idle when blueprint ids empty", () => {
    const { result } = renderHookWithProviders(() => useActivityFeedQuery([], true), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("loads recent comments via blueprintService", async () => {
    const comments = [{ externalId: "c1", text: "hi" }];
    const loadRecentCommentsForBlueprints = vi.fn().mockResolvedValue(comments);
    const blueprintService = {
      loadRecentCommentsForBlueprints,
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useActivityFeedQuery(["bp-b", "bp-a"], true), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(loadRecentCommentsForBlueprints).toHaveBeenCalledWith(
      ["bp-b", "bp-a"],
      expect.any(Date)
    );
    expect(result.current.data).toEqual(comments);
  });
});
