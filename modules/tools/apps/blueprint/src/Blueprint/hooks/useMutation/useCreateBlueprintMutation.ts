import type { BlueprintReference } from "@/Blueprint/typings";
import { toast } from "@cognite/cogs.js";
import { useMutation, useQueryClient } from "@tanstack/react-query";

import { useFetchBlueprintDefinitionName } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";

const useCreateBlueprintMutation = () => {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();

  return useMutation<BlueprintReference, Error, void>({
    mutationFn: async () => {
      if (!blueprintService) {
        throw new Error("Failed, try again");
      }
      return blueprintService.save();
    },
    onSuccess: async (newBlueprintRef: BlueprintReference) => {
      // Cancel any outgoing refetches (so they don't overwrite our optimistic update)
      await queryClient.cancelQueries({ queryKey: [useListBlueprintsName] });

      // Snapshot the previous value
      const previousBlueprints = queryClient.getQueryData<BlueprintReference[]>([
        useListBlueprintsName,
      ]);

      // Optimistically update to the new value
      if (previousBlueprints) {
        queryClient.setQueryData<BlueprintReference[]>(
          [useListBlueprintsName],
          [...previousBlueprints, newBlueprintRef]
        );
      }

      queryClient.removeQueries({
        queryKey: [useFetchBlueprintDefinitionName, newBlueprintRef.externalId],
      });

      return previousBlueprints;
    },
    onError: () => {
      toast.error("You do not have permission to create blueprints.");
    },
  });
};

export default useCreateBlueprintMutation;
