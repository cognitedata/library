import { BLUEPRINT_COMMENTS_QUERY_KEY } from "@/Blueprint/hooks/useQuery/useBlueprintCommentsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useToast } from "@/components/Toast";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { useMutation, useQueryClient } from "@tanstack/react-query";

export function useResolveBlueprintCommentMutation(blueprintExternalId: string | undefined) {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();
  const { showToast } = useToast();

  return useMutation({
    mutationFn: async (vars: { commentExternalId: string; shapeId: string | null }) => {
      if (!blueprintService) throw new Error("No service");
      await blueprintService.resolveBlueprintCommentRoot(vars.commentExternalId);
    },
    onSuccess: async (_void, vars) => {
      await queryClient.invalidateQueries({
        queryKey: [BLUEPRINT_COMMENTS_QUERY_KEY, blueprintExternalId ?? ""],
      });
      const sk =
        vars.shapeId == null || vars.shapeId === ""
          ? BLUEPRINT_LEVEL_COMMENT_MAP_KEY
          : vars.shapeId;
      await queryClient.invalidateQueries({
        queryKey: ["shape-comments", blueprintExternalId ?? "", sk],
      });
    },
    onError: () => {
      showToast({
        title: "Failed to resolve comment",
        message: "Please try again.",
        variant: "error",
      });
    },
  });
}
