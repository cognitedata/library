import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { act, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useResolveBlueprintCommentMutation } from "./useResolveBlueprintCommentMutation";

const { showToast } = vi.hoisted(() => ({
  showToast: vi.fn(),
}));

// Consumed via direct hook import; stubbed to assert toast notifications without full toast UI.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast, hideToast: vi.fn() }),
}));

describe("useResolveBlueprintCommentMutation", () => {
  it("resolves comment via blueprintService", async () => {
    const resolveBlueprintCommentRoot = vi.fn().mockResolvedValue(undefined);
    const blueprintService = { resolveBlueprintCommentRoot } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useResolveBlueprintCommentMutation("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await act(async () => {
      await result.current.mutateAsync({
        commentExternalId: "c1",
        shapeId: "shape-1",
      });
    });

    expect(resolveBlueprintCommentRoot).toHaveBeenCalledWith("c1");
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
  });

  it("shows toast on error", async () => {
    const resolveBlueprintCommentRoot = vi.fn().mockRejectedValue(new Error("fail"));
    const blueprintService = { resolveBlueprintCommentRoot } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useResolveBlueprintCommentMutation("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync({
          commentExternalId: "c1",
          shapeId: null,
        });
      } catch {
        // expected
      }
    });

    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Failed to resolve comment", variant: "error" })
    );
  });
});
