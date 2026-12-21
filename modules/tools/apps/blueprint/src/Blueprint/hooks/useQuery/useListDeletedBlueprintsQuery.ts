import {
  BLUEPRINT_QUERY_STALE_TIME,
  requireBlueprintService,
} from "@/Blueprint/hooks/useQuery/queryUtils";
import { createLaggingListRegistry } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintReference } from "@/Blueprint/typings";
import { useQuery } from "@tanstack/react-query";

export const useListDeletedBlueprintsName = "listDeletedBlueprints";

const deletedListRegistry = createLaggingListRegistry();

export function rememberRecentlyDeletedBlueprint(ref: BlueprintReference): void {
  deletedListRegistry.rememberAdded(ref);
}

export function rememberLeftRecentlyDeleted(
  externalId: string,
  options?: { pending?: boolean }
): void {
  deletedListRegistry.rememberRemoved(externalId, options);
}

export function forgetLeftRecentlyDeleted(externalId: string): void {
  deletedListRegistry.forgetRemoved(externalId);
}

/** Test hook: clear what this session remembers about Recently deleted. */
export function clearRememberedRecentlyDeletedForTests(): void {
  deletedListRegistry.clear();
}

/** Blueprints in Recently deleted; fetched only while `enabled` (the Home filter shows them). */
export function useListDeletedBlueprints(enabled: boolean) {
  const { blueprintService } = useServiceContext();

  return useQuery<BlueprintReference[]>({
    queryKey: [useListDeletedBlueprintsName],
    queryFn: async () => {
      const svc = requireBlueprintService(blueprintService);
      return deletedListRegistry.reconcile(await svc.listRecentlyDeleted());
    },
    enabled: enabled && !!blueprintService,
    staleTime: BLUEPRINT_QUERY_STALE_TIME,
  });
}
