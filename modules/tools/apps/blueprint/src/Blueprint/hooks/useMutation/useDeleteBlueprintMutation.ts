import {
  type OptimisticListRemovalContext,
  optimisticallyRemoveFromBlueprintList,
  restoreRemovedToBlueprintList,
} from "@/Blueprint/hooks/useMutation/optimisticListMutation";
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
import { buildDraftScope } from "@/Blueprint/utils/pending-save/draft-adopt";
import { getDraftStore } from "@/Blueprint/utils/pending-save/draft-store";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useSetRecoilState } from "recoil";

export const deleteBlueprintMutationKey = ["deleteBlueprint"] as const;

export type DeleteMutationContext = OptimisticListRemovalContext;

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
      return optimisticallyRemoveFromBlueprintList(queryClient, [useListBlueprintsName], id);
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
      restoreRemovedToBlueprintList(queryClient, [useListBlueprintsName], id, context);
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
