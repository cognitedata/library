import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingToggleOnlyRef } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { act, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useBlueprintCommentsQuery } from "./useBlueprintCommentsQuery";

describe("useBlueprintCommentsQuery", () => {
  it("is idle without blueprint id", () => {
    const { result } = renderHookWithProviders(() => useBlueprintCommentsQuery(undefined), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("groups comments by shape id in select", async () => {
    const rows: BlueprintComment[] = [
      {
        externalId: "c1",
        blueprintExternalId: "bp-1",
        shapeId: "shape-a",
        parentCommentExternalId: null,
        text: "on shape",
        authorEmail: "u@test.com",
        createdAt: "2026-01-01T00:00:00Z",
        mentionedEmails: [],
        resolved: false,
      },
      {
        externalId: "c2",
        blueprintExternalId: "bp-1",
        shapeId: null,
        parentCommentExternalId: null,
        text: "blueprint level",
        authorEmail: "u@test.com",
        createdAt: "2026-01-02T00:00:00Z",
        mentionedEmails: [],
        resolved: false,
      },
    ];

    const loadNonResolvedRootCommentsForBlueprint = vi.fn().mockResolvedValue(rows);
    const blueprintService = {
      loadNonResolvedRootCommentsForBlueprint,
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useBlueprintCommentsQuery("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.get("shape-a")).toHaveLength(1);
    expect(result.current.data?.get(BLUEPRINT_LEVEL_COMMENT_MAP_KEY)).toHaveLength(1);
  });

  describe("after a rule toggle", () => {
    afterEach(() => {
      pendingToggleOnlyRef.current = false;
      vi.useRealTimers();
    });

    it("pauses polling for the toggle's window only, then goes on polling", async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const load = vi.fn().mockResolvedValue([]);
      const blueprintService = {
        loadNonResolvedRootCommentsForBlueprint: load,
      } as unknown as IBlueprintService;
      pendingToggleOnlyRef.current = true;

      const { result } = renderHookWithProviders(() => useBlueprintCommentsQuery("bp-1"), {
        mockClient: createMockCogniteClient(),
        blueprintService,
      });
      await waitFor(() => expect(result.current.isSuccess).toBe(true));
      expect(load).toHaveBeenCalledTimes(1);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(45_000);
      });

      expect(load.mock.calls.length).toBeGreaterThanOrEqual(3);
    });
  });
});
