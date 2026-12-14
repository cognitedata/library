import { toast } from "@cognite/cogs.js";
import type { UseMutationOptions } from "@tanstack/react-query";
import { useMutation, useQueryClient } from "@tanstack/react-query";

import { applyAccessCacheUpdates } from "@/Blueprint/hooks/useMutation/saveBlueprintCacheUpdates";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { AccessRight, AccessType } from "@/Blueprint/typings";

export type UpdateAccessParams = {
  externalId: string;
  accessRights?: AccessRight[];
  accessType?: AccessType;
};

export const useUpdateAccessMutation = (
  options?: Omit<UseMutationOptions<boolean, Error, UpdateAccessParams, unknown>, "mutationFn">
) => {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();

  return useMutation<boolean, Error, UpdateAccessParams>({
    mutationFn: async ({ externalId, accessRights, accessType }: UpdateAccessParams) => {
      if (!blueprintService) {
        throw new Error("Failed, try again");
      }

      await blueprintService.updateAccess(externalId, accessRights, accessType);
      return true;
    },
    onSuccess: async (data, variables, onMutateResult, context) => {
      // Patches the cached list right away; the refetch it waits on only guards against DMS lag,
      // so the caller doesn't wait for it.
      const cacheUpdated = applyAccessCacheUpdates(queryClient, variables);
      if (options?.onSuccess) {
        await options.onSuccess(data, variables, onMutateResult, context);
      }
      await cacheUpdated;
      // Cancel any outgoing refetches (so they don't overwrite our optimistic update)
      await queryClient.cancelQueries({ queryKey: [useListBlueprintsName] });
      await queryClient.refetchQueries({ queryKey: [useListBlueprintsName] });
    },
    onError: () => {
      toast.error("Failed to update access.");
    },
  });
};

export default useUpdateAccessMutation;
