import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { TOGGLE_FETCH_SUPPRESS_MS, pendingToggleOnlyRef } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { useQuery, useQueryClient } from "@tanstack/react-query";

export const BLUEPRINT_COMMENTS_QUERY_KEY = "blueprint-comments";

/** Mutation key prefix — pair with `useMutation({ mutationKey: [SAVE_COMMENT_MUTATION_KEY, blueprintId] })` */
export const SAVE_COMMENT_MUTATION_KEY = "save-comment";

export function useBlueprintCommentsQuery(blueprintExternalId: string | undefined) {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();

  return useQuery({
    queryKey: [BLUEPRINT_COMMENTS_QUERY_KEY, blueprintExternalId ?? ""],
    enabled: Boolean(blueprintExternalId && blueprintService),
    staleTime: 5 * 60 * 1000, // 5 minutes — comments don't change with rule toggles
    queryFn: () => blueprintService!.loadNonResolvedRootCommentsForBlueprint(blueprintExternalId!),
    select: (rows): Map<string, BlueprintComment[]> => {
      const m = new Map<string, BlueprintComment[]>();
      for (const r of rows) {
        const key = r.shapeId ?? BLUEPRINT_LEVEL_COMMENT_MAP_KEY;
        const arr = m.get(key) ?? [];
        arr.push(r);
        m.set(key, arr);
      }
      return m;
    },
    refetchInterval: () => {
      // Hold the next poll back until the toggle's evaluation window is over.
      if (pendingToggleOnlyRef.current) return TOGGLE_FETCH_SUPPRESS_MS;
      return queryClient.isMutating({ mutationKey: [SAVE_COMMENT_MUTATION_KEY] }) ? false : 31_000;
    },
  });
}
