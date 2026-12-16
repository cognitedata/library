import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintComment } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useBlueprintCommentsQuery } from "./useBlueprintCommentsQuery";
import { useShapeCommentsQuery } from "./useShapeCommentsQuery";

function makeComment(
  partial: Partial<BlueprintComment> & Pick<BlueprintComment, "shapeId">
): BlueprintComment {
  return {
    externalId: "c1",
    blueprintExternalId: "bp1",
    parentCommentExternalId: null,
    text: "hi",
    authorEmail: "a@b.com",
    createdAt: new Date().toISOString(),
    mentionedEmails: [],
    resolved: false,
    ...partial,
  };
}

describe("useShapeCommentsQuery", () => {
  it("is idle when blueprintService missing", () => {
    const { result } = renderHookWithProviders(() => useShapeCommentsQuery("bp1", "shape1", true), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("loads comments for shape", async () => {
    const rows = [makeComment({ shapeId: "shape1", externalId: "c1" })];
    const loadCommentsForShape = vi.fn().mockResolvedValue(rows);
    const blueprintService = { loadCommentsForShape } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useShapeCommentsQuery("bp1", "shape1", true), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(loadCommentsForShape).toHaveBeenCalledWith("bp1", "shape1");
    expect(result.current.data).toEqual(rows);
  });

  it("loads blueprint-level thread when shapeId is null", async () => {
    const rows = [makeComment({ shapeId: null, externalId: "c1" })];
    const loadCommentsForShape = vi.fn().mockResolvedValue(rows);
    const blueprintService = { loadCommentsForShape } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useShapeCommentsQuery("bp1", null, true), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(loadCommentsForShape).toHaveBeenCalledWith("bp1", null);
    expect(result.current.data).toEqual(rows);
  });
});

describe("useBlueprintCommentsQuery", () => {
  it("is idle when blueprintService missing", () => {
    const { result } = renderHookWithProviders(() => useBlueprintCommentsQuery("bp1"), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current.fetchStatus).toBe("idle");
  });

  it("groups comments by shapeId in a Map", async () => {
    const rows = [
      makeComment({ shapeId: "s1", externalId: "a" }),
      makeComment({ shapeId: "s1", externalId: "b" }),
      makeComment({ shapeId: "s2", externalId: "c" }),
      makeComment({ shapeId: null, externalId: "d" }),
    ];
    const loadNonResolvedRootCommentsForBlueprint = vi.fn().mockResolvedValue(rows);
    const blueprintService = {
      loadNonResolvedRootCommentsForBlueprint,
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useBlueprintCommentsQuery("bp1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(loadNonResolvedRootCommentsForBlueprint).toHaveBeenCalledWith("bp1");
    const map = result.current.data;
    expect(map).toBeInstanceOf(Map);
    expect(map?.get("s1")).toHaveLength(2);
    expect(map?.get("s2")).toHaveLength(1);
    expect(map?.get(BLUEPRINT_LEVEL_COMMENT_MAP_KEY)).toHaveLength(1);
  });
});
