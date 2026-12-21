import {
  type OptimisticListRemovalContext,
  optimisticallyRemoveFromBlueprintList,
  restoreRemovedToBlueprintList,
} from "@/Blueprint/hooks/useMutation/optimisticListMutation";
import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import { getBlueprintArchivedStateQueryKey } from "@/Blueprint/hooks/useQuery/useBlueprintArchivedStateQuery";
import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import {
  forgetDeletedBlueprint,
  rememberCreatedBlueprint,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import {
  forgetLeftRecentlyDeleted,
  rememberLeftRecentlyDeleted,
  useListDeletedBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintReference } from "@/Blueprint/typings";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useMutation, useQueryClient } from "@tanstack/react-query";

export const restoreBlueprintMutationKey = ["restoreBlueprint"] as const;

/** Restore: takes a blueprint out of Recently deleted (Home row menu and the blueprint's link). */
export function useRestoreBlueprintMutation() {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();
  const toastContext = useOptionalToast();

  return useMutation<void, Error, BlueprintReference, OptimisticListRemovalContext>({
    mutationKey: restoreBlueprintMutationKey,
    mutationFn: async (blueprint) => {
      await requireBlueprintService(blueprintService).restore(blueprint.externalId);
    },
    onMutate: async (blueprint) => {
      rememberLeftRecentlyDeleted(blueprint.externalId, { pending: true });
      const context = await optimisticallyRemoveFromBlueprintList(
        queryClient,
        [useListDeletedBlueprintsName],
        blueprint.externalId
      );
      return { ...context, name: blueprint.name };
    },
    onSuccess: (_data, blueprint) => {
      const {
        isArchived: _isArchived,
        deletedAt: _deletedAt,
        deletedBy: _deletedBy,
        ...restored
      } = blueprint;
      rememberLeftRecentlyDeleted(blueprint.externalId);
      forgetDeletedBlueprint(blueprint.externalId);
      rememberCreatedBlueprint(restored);
      queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (prev) =>
        prev && !prev.some((bp) => bp.externalId === restored.externalId)
          ? [restored, ...prev]
          : prev
      );
      // Opening it again must load it, not replay the "in Recently deleted" result.
      const queryKey = getFetchBlueprintDefinitionQueryKey(blueprint.externalId);
      queryClient.removeQueries({ queryKey, type: "inactive" });
      void queryClient.invalidateQueries({ queryKey });
      void queryClient.invalidateQueries({
        queryKey: getBlueprintArchivedStateQueryKey(blueprint.externalId),
      });
      void queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
      void queryClient.invalidateQueries({ queryKey: [useListDeletedBlueprintsName] });
      toastContext?.showToast({
        title: blueprint.name ? `Restored "${blueprint.name}"` : "Blueprint restored",
        variant: "success",
      });
    },
    onError: (error, blueprint, context) => {
      forgetLeftRecentlyDeleted(blueprint.externalId);
      restoreRemovedToBlueprintList(
        queryClient,
        [useListDeletedBlueprintsName],
        blueprint.externalId,
        context
      );
      toastContext?.showToast({
        title: `Failed to restore blueprint: ${error?.message || "Unknown error"}`,
        variant: "error",
      });
    },
  });
}
