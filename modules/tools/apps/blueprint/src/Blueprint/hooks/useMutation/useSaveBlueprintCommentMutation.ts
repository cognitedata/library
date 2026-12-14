import {
  BLUEPRINT_COMMENTS_QUERY_KEY,
  SAVE_COMMENT_MUTATION_KEY,
} from "@/Blueprint/hooks/useQuery/useBlueprintCommentsQuery";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import {
  type CommentAnchor,
  hasCommentAnchor,
  resolveCommentAnchorOnCanvas,
  resolveCommentAnchors,
} from "@/Blueprint/utils/comment-anchor";
import { useToast } from "@/components/Toast";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useRecoilCallback } from "recoil";

function shapeCommentsCacheKey(
  blueprintExternalId: string,
  shapeId: string | null
): readonly [string, string, string] {
  return [
    "shape-comments",
    blueprintExternalId,
    shapeId == null || shapeId === "" ? BLUEPRINT_LEVEL_COMMENT_MAP_KEY : shapeId,
  ];
}

function mergeOptimisticCommentIntoMap(
  prev: Map<string, BlueprintComment[]> | undefined,
  c: BlueprintComment
): Map<string, BlueprintComment[]> {
  const base = prev ?? new Map<string, BlueprintComment[]>();
  const next = new Map(base);
  const key = c.shapeId == null || c.shapeId === "" ? BLUEPRINT_LEVEL_COMMENT_MAP_KEY : c.shapeId;
  const row = next.get(key) ?? [];
  if (row.some((x) => x.externalId === c.externalId)) return next;
  next.set(key, [...row, c]);
  return next;
}

/** The commented shape's link and sheet: from the live canvas, else from the last export. */
function useCommentAnchorReader() {
  const { ornateViewer } = useBlueprintContext();
  return useRecoilCallback(
    ({ snapshot }) =>
      (shapeId: string): CommentAnchor | undefined => {
        const stage = ornateViewer?.current?.stage;
        const anchor =
          (stage ? resolveCommentAnchorOnCanvas(stage, shapeId) : undefined) ??
          resolveCommentAnchors(
            snapshot.getLoadable(activeBlueprintAtom).getValue()?.ornateShapes,
            [shapeId]
          ).get(shapeId);
        return hasCommentAnchor(anchor) ? anchor : undefined;
      },
    [ornateViewer]
  );
}

export function useSaveBlueprintCommentMutation(blueprintExternalId: string | undefined) {
  const { blueprintService, user } = useServiceContext();
  const queryClient = useQueryClient();
  const { showToast } = useToast();
  const readCommentAnchor = useCommentAnchorReader();

  return useMutation({
    mutationKey: [SAVE_COMMENT_MUTATION_KEY, blueprintExternalId ?? ""],
    mutationFn: async (input: {
      shapeId: string | null;
      parentCommentExternalId: string | null;
      text: string;
      mentionedEmails: string[];
    }) => {
      if (!blueprintService || !blueprintExternalId) {
        throw new Error("Blueprint service unavailable");
      }
      const authorEmail = user?.email ?? "unknown@user";
      const anchor = input.shapeId ? readCommentAnchor(input.shapeId) : undefined;
      return blueprintService.saveBlueprintComment({
        blueprintExternalId,
        shapeId: input.shapeId,
        parentCommentExternalId: input.parentCommentExternalId,
        text: input.text,
        authorEmail,
        mentionedEmails: input.mentionedEmails,
        ...(anchor ? { anchor } : {}),
      });
    },
    onMutate: async (vars) => {
      const key = [BLUEPRINT_COMMENTS_QUERY_KEY, blueprintExternalId ?? ""] as const;
      const previous = queryClient.getQueryData<Map<string, BlueprintComment[]>>(key);
      const optimisticId = `pending-${Date.now()}`;
      const optimistic: BlueprintComment = {
        externalId: optimisticId,
        blueprintExternalId: blueprintExternalId ?? "",
        shapeId: vars.shapeId,
        parentCommentExternalId: vars.parentCommentExternalId,
        text: vars.text,
        authorEmail: user?.email ?? "unknown@user",
        createdAt: new Date().toISOString(),
        mentionedEmails: vars.mentionedEmails,
        resolved: false,
      };
      queryClient.setQueryData<Map<string, BlueprintComment[]>>(key, (old) =>
        mergeOptimisticCommentIntoMap(old, optimistic)
      );
      return { previous, optimisticId };
    },
    onError: (_err, _vars, ctx) => {
      const qk = [BLUEPRINT_COMMENTS_QUERY_KEY, blueprintExternalId ?? ""];
      if (ctx?.previous !== undefined) {
        queryClient.setQueryData(qk, ctx.previous);
      }
      showToast({
        title: "Comment failed",
        message: "Comment failed to save",
        variant: "error",
      });
    },
    onSuccess: async (_extId, vars) => {
      await queryClient.invalidateQueries({
        queryKey: [BLUEPRINT_COMMENTS_QUERY_KEY, blueprintExternalId ?? ""],
      });
      await queryClient.invalidateQueries({
        queryKey: shapeCommentsCacheKey(blueprintExternalId ?? "", vars.shapeId),
      });
    },
  });
}
