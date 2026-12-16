import { BLUEPRINT_COMMENTS_QUERY_KEY } from "@/Blueprint/hooks/useQuery/useBlueprintCommentsQuery";
import { BlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate";
import { createMockCogniteClient, makeUser } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createKonvaStage } from "@/test-utils/konva-mock";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import Konva from "konva";
import { createElement } from "react";
import { useSetRecoilState } from "recoil";
import { describe, expect, it, vi } from "vitest";
import { useSaveBlueprintCommentMutation } from "./useSaveBlueprintCommentMutation";

const { showToast } = vi.hoisted(() => ({
  showToast: vi.fn(),
}));

// Consumed via a direct hook import; stubbed to spy on toast alerts without mounting ToastProvider.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast, hideToast: vi.fn() }),
}));

describe("useSaveBlueprintCommentMutation", () => {
  it("saves comment via blueprintService", async () => {
    const saveBlueprintComment = vi.fn().mockResolvedValue("comment-ext-1");
    const blueprintService = { saveBlueprintComment } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useSaveBlueprintCommentMutation("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      user: makeUser({ email: "author@test.com" }),
    });

    await act(async () => {
      await result.current.mutateAsync({
        shapeId: "shape-1",
        parentCommentExternalId: null,
        text: "New comment",
        mentionedEmails: [],
      });
    });

    expect(saveBlueprintComment).toHaveBeenCalledWith({
      blueprintExternalId: "bp-1",
      shapeId: "shape-1",
      parentCommentExternalId: null,
      text: "New comment",
      authorEmail: "author@test.com",
      mentionedEmails: [],
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
  });

  it("optimistically adds blueprint-level comment to cache", async () => {
    const queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    const key = [BLUEPRINT_COMMENTS_QUERY_KEY, "bp-1"] as const;
    queryClient.setQueryData<Map<string, BlueprintComment[]>>(key, new Map());

    let resolveSave!: (value: string) => void;
    const saveBlueprintComment = vi.fn(
      () =>
        new Promise<string>((resolve) => {
          resolveSave = resolve;
        })
    );
    const blueprintService = { saveBlueprintComment } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useSaveBlueprintCommentMutation("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      user: makeUser({ email: "author@test.com" }),
      queryClient,
    });

    await act(async () => {
      const pending = result.current.mutateAsync({
        shapeId: null,
        parentCommentExternalId: null,
        text: "Optimistic",
        mentionedEmails: [],
      });
      await waitFor(() => {
        const map = queryClient.getQueryData<Map<string, BlueprintComment[]>>(key);
        expect(map?.get(BLUEPRINT_LEVEL_COMMENT_MAP_KEY)?.[0]?.text).toBe("Optimistic");
      });
      resolveSave("saved-id");
      await pending;
    });

    expect(result.current.isSuccess).toBe(true);
  });

  it("rolls back cache and shows toast on error", async () => {
    const queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
    const key = [BLUEPRINT_COMMENTS_QUERY_KEY, "bp-1"] as const;
    const previous = new Map<string, BlueprintComment[]>();
    queryClient.setQueryData(key, previous);

    const saveBlueprintComment = vi.fn().mockRejectedValue(new Error("save failed"));
    const blueprintService = { saveBlueprintComment } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useSaveBlueprintCommentMutation("bp-1"), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      user: makeUser(),
      queryClient,
    });

    await act(async () => {
      try {
        await result.current.mutateAsync({
          shapeId: "s1",
          parentCommentExternalId: null,
          text: "fail",
          mentionedEmails: [],
        });
      } catch {
        // expected
      }
    });

    expect(queryClient.getQueryData(key)).toBe(previous);
    expect(showToast).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Comment failed", variant: "error" })
    );
  });

  it("sends the commented shape's link and sheet from the last export", async () => {
    const saveBlueprintComment = vi.fn().mockResolvedValue("comment-ext-2");
    const blueprintService = { saveBlueprintComment } as unknown as IBlueprintService;
    const sheetRef = { space: "sp_files", externalId: "pid.pdf" };
    const definition = makeBlueprintDefinition({
      externalId: "bp-1",
      ornateShapes: [
        makeCanvasShape({ attrs: { id: "sheet-1", type: "FILE_URL", fileReference: sheetRef } }),
        makeCanvasShape({
          attrs: { id: "rect-1", parentFileId: "sheet-1", coreAssetExternalId: "asset-1" },
        }),
        makeCanvasShape({ attrs: { id: "plain" } }),
      ] as never,
    });

    const { result } = renderHookWithProviders(
      () => ({
        mutation: useSaveBlueprintCommentMutation("bp-1"),
        setBlueprint: useSetRecoilState(activeBlueprintAtom),
      }),
      { mockClient: createMockCogniteClient(), blueprintService, user: makeUser() }
    );
    act(() => result.current.setBlueprint(definition));
    const comment = (shapeId: string) => ({
      shapeId,
      parentCommentExternalId: null,
      text: "On a shape",
      mentionedEmails: [],
    });
    await act(async () => {
      await result.current.mutation.mutateAsync(comment("rect-1"));
      await result.current.mutation.mutateAsync(comment("plain"));
    });

    expect(saveBlueprintComment).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        shapeId: "rect-1",
        anchor: {
          linkedResource: { externalId: "asset-1", space: undefined, type: "asset" },
          sheetFile: sheetRef,
        },
      })
    );
    expect(saveBlueprintComment.mock.calls[1]?.[0]).not.toHaveProperty("anchor");
  });

  it("prefers the live canvas when a blueprint is open", async () => {
    const saveBlueprintComment = vi.fn().mockResolvedValue("comment-ext-3");
    const blueprintService = { saveBlueprintComment } as unknown as IBlueprintService;
    const { stage } = createKonvaStage();
    const layer = new Konva.Layer();
    stage.add(layer);
    layer.add(new Konva.Rect({ id: "rect-1", coreTimeseriesExternalId: "ts-live" }));
    const ornateViewer = { current: { stage } as unknown as CogniteOrnate };
    let save: ReturnType<typeof useSaveBlueprintCommentMutation> | undefined;
    const Probe = () => {
      save = useSaveBlueprintCommentMutation("bp-1");
      return null;
    };

    renderWithProviders(
      createElement(
        BlueprintContext.Provider,
        { value: { ornateViewer, setOrnateViewer: vi.fn() } },
        createElement(Probe)
      ),
      { mockClient: createMockCogniteClient(), blueprintService, user: makeUser() }
    );
    await act(async () => {
      await save?.mutateAsync({
        shapeId: "rect-1",
        parentCommentExternalId: null,
        text: "Live",
        mentionedEmails: [],
      });
    });

    expect(saveBlueprintComment).toHaveBeenCalledWith(
      expect.objectContaining({
        anchor: { linkedResource: { externalId: "ts-live", space: undefined, type: "timeseries" } },
      })
    );
  });

  it("throws when blueprint service unavailable", async () => {
    const { result } = renderHookWithProviders(() => useSaveBlueprintCommentMutation(undefined), {
      mockClient: createMockCogniteClient(),
    });

    await expect(
      result.current.mutateAsync({
        shapeId: null,
        parentCommentExternalId: null,
        text: "x",
        mentionedEmails: [],
      })
    ).rejects.toThrow("Blueprint service unavailable");
  });
});
