import {
  BLUEPRINT_QUERY_STALE_TIME,
  requireBlueprintService,
} from "@/Blueprint/hooks/useQuery/queryUtils";
import type { BlueprintReference } from "@/Blueprint/typings";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";

export { useListBlueprintsName };

const REGISTRY_TTL_MS = 60_000;

type RememberedEntry = {
  rememberedAt: number;
  /** The mutation is still running: kept until it settles, whatever its age. */
  pending: boolean;
};

/**
 * Session-level overlay for DMS blueprint lists that lag behind writes.
 * Pending rows stay until settled; settled rows hold for 60 seconds.
 */
export function createLaggingListRegistry() {
  const added = new Map<string, RememberedEntry & { ref: BlueprintReference }>();
  const removed = new Map<string, RememberedEntry>();

  const isExpired = (entry: RememberedEntry, now: number) =>
    !entry.pending && now - entry.rememberedAt > REGISTRY_TTL_MS;

  return {
    rememberAdded(ref: BlueprintReference, options?: { pending?: boolean }) {
      removed.delete(ref.externalId);
      added.set(ref.externalId, {
        ref,
        rememberedAt: Date.now(),
        pending: options?.pending === true,
      });
    },
    forgetAdded(externalId: string) {
      added.delete(externalId);
    },
    rememberRemoved(externalId: string, options?: { pending?: boolean }) {
      added.delete(externalId);
      removed.set(externalId, {
        rememberedAt: Date.now(),
        pending: options?.pending === true,
      });
    },
    forgetRemoved(externalId: string) {
      removed.delete(externalId);
    },
    clear() {
      added.clear();
      removed.clear();
    },
    reconcile(fetched: BlueprintReference[]): BlueprintReference[] {
      const now = Date.now();
      for (const [id, entry] of added) {
        if (isExpired(entry, now)) added.delete(id);
      }
      for (const [id, entry] of removed) {
        if (isExpired(entry, now)) removed.delete(id);
      }
      const visible = fetched.filter((bp) => !removed.has(bp.externalId));
      const missing = [...added.values()]
        .map((entry) => entry.ref)
        .filter(
          (ref) =>
            !removed.has(ref.externalId) && !visible.some((bp) => bp.externalId === ref.externalId)
        );
      return missing.length > 0 ? [...missing, ...visible] : visible;
    },
  };
}

const activeListRegistry = createLaggingListRegistry();

/**
 * Registers a newly created/duplicated blueprint reference in a session-level registry.
 * During list queries, if the server's list has not yet indexed this blueprint, it will be
 * merged back into the list while pending and for up to 60 seconds after creation.
 */
export function rememberCreatedBlueprint(
  ref: BlueprintReference,
  options?: { pending?: boolean }
): void {
  activeListRegistry.rememberAdded(ref, options);
}

export function forgetCreatedBlueprint(externalId: string): void {
  activeListRegistry.forgetAdded(externalId);
}

/** A blueprint this session is deleting (or just deleted) is left out of lagging list fetches. */
export function rememberDeletedBlueprint(
  externalId: string,
  options?: { pending?: boolean }
): void {
  activeListRegistry.rememberRemoved(externalId, options);
}

export function forgetDeletedBlueprint(externalId: string): void {
  activeListRegistry.forgetRemoved(externalId);
}

/** Test hook: clear remembered session-created and deleted blueprints. */
export function clearRememberedCreatedBlueprintsForTests(): void {
  activeListRegistry.clear();
}

const useListBlueprints = () => {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();

  const query = useQuery<BlueprintReference[]>({
    queryKey: [useListBlueprintsName],
    queryFn: async () => {
      const svc = requireBlueprintService(blueprintService);
      const mergedList = activeListRegistry.reconcile(await svc.list());

      // DMS lists lag behind writes: never let "Last edited" move back past a save or rename this
      // session already recorded, or the row jumps down and back up.
      const cachedTimes = new Map(
        (queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]) ?? []).map(
          (bp) => [bp.externalId, bp.lastOpened]
        )
      );
      return mergedList.map((bp) => {
        const cached = cachedTimes.get(bp.externalId);
        return cached !== undefined && cached > bp.lastOpened ? { ...bp, lastOpened: cached } : bp;
      });
    },
    enabled: !!blueprintService,
    staleTime: BLUEPRINT_QUERY_STALE_TIME,
    refetchOnMount: "always",
  });

  return query;
};

export default useListBlueprints;
