import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import {
  forgetDeletedBlueprint,
  rememberDeletedBlueprint,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import {
  rememberRecentlyDeletedBlueprint,
  useListDeletedBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference } from "@/Blueprint/typings";
import { buildDraftScope } from "@/Blueprint/utils/pending-save/draft-adopt";
import { getDraftStore } from "@/Blueprint/utils/pending-save/draft-store";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useSetRecoilState } from "recoil";

export const deleteBlueprintMutationKey = ["deleteBlueprint"] as const;

export type DeleteMutationContext = {
  removed?: { ref: BlueprintReference; index: number };
  name?: string;
};

/** Delete: moves the blueprint to Recently deleted, in the background (see `pendingBlueprintOpsAtom`). */
const useDeleteBlueprintMutation = () => {
  const { blueprintService, client, user } = useServiceContext();
  const queryClient = useQueryClient();
  const toastContext = useOptionalToast();
  const setPendingOps = useSetRecoilState(pendingBlueprintOpsAtom);

  return useMutation<void, Error, string, DeleteMutationContext>({
    mutationKey: deleteBlueprintMutationKey,
    mutationFn: async (id: string) => {
      const svc = requireBlueprintService(blueprintService);
      await svc.archive(id);
    },
    onMutate: async (id: string) => {
      setPendingOps((prev) => ({
        ...prev,
        deleting: prev.deleting.includes(id) ? prev.deleting : [...prev.deleting, id],
      }));
      // Home refetches on mount (in-sheet delete lands there at once); the row must stay gone.
      rememberDeletedBlueprint(id, { pending: true });

      // Cancel any outgoing refetches (so they don't overwrite our optimistic update). A first
      // load is left running: cancelling it would strand the list loading, and it leaves the
      // row out via the session registry anyway.
      if (queryClient.getQueryData([useListBlueprintsName]) !== undefined) {
        await queryClient.cancelQueries({ queryKey: [useListBlueprintsName] });
      }

      const previousBlueprints = queryClient.getQueryData<BlueprintReference[]>([
        useListBlueprintsName,
      ]);

      const index = previousBlueprints?.findIndex((bp) => bp.externalId === id) ?? -1;
      const removed =
        previousBlueprints && index >= 0 ? { ref: previousBlueprints[index], index } : undefined;
      const name = removed?.ref.name;

      // Optimistically update to the new value
      if (removed) {
        queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (prev) =>
          prev?.filter((bp) => bp.externalId !== id)
        );
      }

      return { removed, name };
    },
    onSuccess: (_data, id, context) => {
      rememberDeletedBlueprint(id);
      if (context?.removed) {
        rememberRecentlyDeletedBlueprint({
          ...context.removed.ref,
          isArchived: true,
          deletedAt: Date.now(),
          ...(user ? { deletedBy: user } : {}),
        });
      }
      // Opening the link again must load the blueprint (and meet the notice), not show the
      // editable copy cached from before it was deleted.
      queryClient.removeQueries({ queryKey: getFetchBlueprintDefinitionQueryKey(id) });
      // On successful delete, invalidate to ensure server state is in sync
      queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
      void queryClient.invalidateQueries({ queryKey: [useListDeletedBlueprintsName] });
      const name = context?.name;
      toastContext?.showToast({
        title: name ? `Deleted "${name}"` : "Blueprint deleted",
        message: "You can restore it from Recently deleted.",
        variant: "delete",
      });

      const scope = buildDraftScope(client, user);
      if (scope) {
        void getDraftStore().removeAllForBlueprint(scope, id);
      }
    },
    // Put back only the removed row: other deletes or duplicates may have changed the list since.
    onError: (error, id, context) => {
      forgetDeletedBlueprint(id);
      const removed = context?.removed;
      const current = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
      if (removed && current) {
        if (!current.some((bp) => bp.externalId === id)) {
          const next = [...current];
          next.splice(Math.min(removed.index, next.length), 0, removed.ref);
          queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], next);
        }
      } else {
        void queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
      }
      const message = error?.message || "Unknown error";
      toastContext?.showToast({
        title: `Failed to delete blueprint: ${message}`,
        variant: "error",
      });
    },
    onSettled: (_data, _error, id) => {
      setPendingOps((prev) => ({
        ...prev,
        deleting: prev.deleting.filter((item) => item !== id),
      }));
    },
  });
};

export default useDeleteBlueprintMutation;
