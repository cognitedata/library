import type { UseMutationOptions } from "@tanstack/react-query";
import { useMutation, useQueryClient } from "@tanstack/react-query";

import {
  getFetchBlueprintDefinitionQueryKey,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { useOptionalToast } from "@/components/Toast/ToastProvider";

export type RenameBlueprintParams = {
  externalId: string;
  name: string;
};

type DefinitionCacheEntry = { definition: BlueprintDefinition; reference: BlueprintReference };

type RenameContext = {
  /** A rename is an edit, so it is also the blueprint's new "Last edited" time. */
  editedAt: number;
  previousList: BlueprintReference[] | undefined;
  previousDefinition: DefinitionCacheEntry | undefined;
};

export const useRenameBlueprintMutation = (
  options?: Omit<
    UseMutationOptions<void, Error, RenameBlueprintParams, RenameContext>,
    "mutationFn"
  >
) => {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();
  const toast = useOptionalToast();

  const patchCaches = ({ externalId, name }: RenameBlueprintParams, editedAt: number) => {
    queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (old) =>
      old?.map((bp) =>
        bp.externalId === externalId
          ? { ...bp, name, lastOpened: Math.max(bp.lastOpened, editedAt) }
          : bp
      )
    );
    queryClient.setQueryData<DefinitionCacheEntry>(
      getFetchBlueprintDefinitionQueryKey(externalId),
      (old) =>
        old
          ? {
              definition: {
                ...old.definition,
                name,
                lastOpened: Math.max(old.definition.lastOpened, editedAt),
              },
              reference: {
                ...old.reference,
                name,
                lastOpened: Math.max(old.reference.lastOpened, editedAt),
              },
            }
          : old
    );
  };

  return useMutation<void, Error, RenameBlueprintParams, RenameContext>({
    ...options,
    mutationFn: async ({ externalId, name }) => {
      const svc = requireBlueprintService(blueprintService);
      if (!svc.renameBlueprint) throw new Error("Renaming blueprints isn't available");
      await svc.renameBlueprint(externalId, name);
    },
    onMutate: async (variables, context) => {
      await queryClient.cancelQueries({ queryKey: [useListBlueprintsName] });
      const previousList = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
      const previousDefinition = queryClient.getQueryData<DefinitionCacheEntry>(
        getFetchBlueprintDefinitionQueryKey(variables.externalId)
      );
      const editedAt = Date.now();
      patchCaches(variables, editedAt);
      await options?.onMutate?.(variables, context);
      return { editedAt, previousList, previousDefinition };
    },
    onSuccess: (data, variables, onMutateResult, context) => {
      // The list may briefly return the old name (DMS lags); put the new one back after it lands.
      void queryClient
        .invalidateQueries({ queryKey: [useListBlueprintsName] })
        .then(() => patchCaches(variables, onMutateResult.editedAt));
      return options?.onSuccess?.(data, variables, onMutateResult, context);
    },
    onError: (error, variables, onMutateResult, context) => {
      if (onMutateResult) {
        queryClient.setQueryData([useListBlueprintsName], onMutateResult.previousList);
        queryClient.setQueryData(
          getFetchBlueprintDefinitionQueryKey(variables.externalId),
          onMutateResult.previousDefinition
        );
      }
      toast?.showToast({
        title: "Couldn't rename the blueprint",
        message: error.message,
        variant: "error",
      });
      return options?.onError?.(error, variables, onMutateResult, context);
    },
  });
};

export default useRenameBlueprintMutation;
