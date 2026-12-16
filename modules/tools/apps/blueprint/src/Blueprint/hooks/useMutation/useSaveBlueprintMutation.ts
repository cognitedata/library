import { isBlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { toast } from "@cognite/cogs.js";
import { useMutation, useQueryClient } from "@tanstack/react-query";

import { applySaveBlueprintCacheUpdates } from "@/Blueprint/hooks/useMutation/saveBlueprintCacheUpdates";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";

interface UseSaveBlueprintMutationOptions {
  onSuccess?: (saved: BlueprintDefinition, result: BlueprintReference) => void;
  onError?: (error: Error, saved: BlueprintDefinition) => void;
  /** The caller reports failures itself (retries, top-bar status), so no toast per failure. */
  silentErrors?: boolean;
  /**
   * A refused save (`BlueprintSaveSkippedError`) is normally ignored, the page retries it. A
   * caller waiting for a confirmed save sets this so `onError` also hears about it (no toast).
   */
  reportSkipped?: boolean;
  /**
   * Return false for a save a newer one has superseded: it must not write its (older) rule graph
   * into the definition cache. `onSuccess` still runs.
   */
  shouldUpdateCache?: (saved: BlueprintDefinition) => boolean;
}

const useSaveBlueprintMutation = (options?: UseSaveBlueprintMutationOptions) => {
  const { blueprintService, user } = useServiceContext();
  const queryClient = useQueryClient();

  return useMutation<BlueprintReference, Error, BlueprintDefinition>({
    mutationFn: async (nextBlueprint: BlueprintDefinition) => {
      return blueprintService!.save(nextBlueprint);
    },
    onSuccess: async (data, variables) => {
      if (options?.shouldUpdateCache?.(variables) !== false) {
        await applySaveBlueprintCacheUpdates(queryClient, variables, {
          fallbackCreatedBy: user,
          savedAt: data.lastOpened,
        });
      }
      options?.onSuccess?.(variables, data);
    },
    onError: (error, variables) => {
      if (isBlueprintSaveSkippedError(error)) {
        if (options?.reportSkipped) options.onError?.(error, variables);
        return;
      }
      if (!options?.silentErrors) {
        const message = error?.message || "Unknown error";
        toast.error(`Failed to save blueprint: ${message}`);
      }
      options?.onError?.(error, variables);
    },
  });
};

export default useSaveBlueprintMutation;
