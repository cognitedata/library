import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import {
  type RecentlyDeletedMutationContext,
  forgetLeftRecentlyDeleted,
  putBackInRecentlyDeletedList,
  rememberLeftRecentlyDeleted,
  removeFromRecentlyDeletedList,
  useListDeletedBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import { buildDraftScope } from "@/Blueprint/utils/pending-save/draft-adopt";
import { getDraftStore } from "@/Blueprint/utils/pending-save/draft-store";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useSetRecoilState } from "recoil";

export const deleteBlueprintPermanentlyMutationKey = ["deleteBlueprintPermanently"] as const;

/** Delete permanently, from Recently deleted. Runs in the background like Delete. */
export function useDeleteBlueprintPermanentlyMutation() {
  const { blueprintService, client, user } = useServiceContext();
  const queryClient = useQueryClient();
  const toastContext = useOptionalToast();
  const setPendingOps = useSetRecoilState(pendingBlueprintOpsAtom);

  return useMutation<void, Error, string, RecentlyDeletedMutationContext>({
    mutationKey: deleteBlueprintPermanentlyMutationKey,
    mutationFn: async (id) => {
      await requireBlueprintService(blueprintService).delete(id);
    },
    onMutate: async (id) => {
      setPendingOps((prev) => ({
        ...prev,
        deleting: prev.deleting.includes(id) ? prev.deleting : [...prev.deleting, id],
      }));
      rememberLeftRecentlyDeleted(id, { pending: true });
      return removeFromRecentlyDeletedList(queryClient, id);
    },
    onSuccess: (_data, id, context) => {
      rememberLeftRecentlyDeleted(id);
      void queryClient.invalidateQueries({ queryKey: [useListDeletedBlueprintsName] });
      const name = context?.name;
      toastContext?.showToast({
        title: name ? `Deleted "${name}" permanently` : "Blueprint deleted permanently",
        variant: "delete",
      });
      const scope = buildDraftScope(client, user);
      if (scope) {
        void getDraftStore().removeAllForBlueprint(scope, id);
      }
    },
    onError: (error, id, context) => {
      forgetLeftRecentlyDeleted(id);
      putBackInRecentlyDeletedList(queryClient, id, context);
      toastContext?.showToast({
        title: `Failed to delete blueprint permanently: ${error?.message || "Unknown error"}`,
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
}
