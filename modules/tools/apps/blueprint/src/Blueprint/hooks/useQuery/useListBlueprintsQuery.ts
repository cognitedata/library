import {
  BLUEPRINT_QUERY_STALE_TIME,
  requireBlueprintService,
} from "@/Blueprint/hooks/useQuery/queryUtils";
import type { BlueprintReference } from "@/Blueprint/typings";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";

export { useListBlueprintsName };

const CREATED_REGISTRY_TTL_MS = 60_000;

type RememberedEntry = {
  rememberedAt: number;
  /** The create or delete is still running: kept until it settles, whatever its age. */
  pending: boolean;
};

type RememberedBlueprint = RememberedEntry & { ref: BlueprintReference };

const sessionCreatedBlueprints = new Map<string, RememberedBlueprint>();
const sessionDeletedBlueprints = new Map<string, RememberedEntry>();

const isExpired = (entry: RememberedEntry, now: number) =>
  !entry.pending && now - entry.rememberedAt > CREATED_REGISTRY_TTL_MS;

/**
 * Registers a newly created/duplicated blueprint reference in a session-level registry.
 * During list queries, if the server's list has not yet indexed this blueprint, it will be
 * merged back into the list while pending and for up to 60 seconds after creation.
 */
export function rememberCreatedBlueprint(
  ref: BlueprintReference,
  options?: { pending?: boolean }
): void {
  sessionCreatedBlueprints.set(ref.externalId, {
    ref,
    rememberedAt: Date.now(),
    pending: options?.pending === true,
  });
}

export function forgetCreatedBlueprint(externalId: string): void {
  sessionCreatedBlueprints.delete(externalId);
}

/** A blueprint this session is deleting (or just deleted) is left out of lagging list fetches. */
export function rememberDeletedBlueprint(
  externalId: string,
  options?: { pending?: boolean }
): void {
  sessionDeletedBlueprints.set(externalId, {
    rememberedAt: Date.now(),
    pending: options?.pending === true,
  });
}

export function forgetDeletedBlueprint(externalId: string): void {
  sessionDeletedBlueprints.delete(externalId);
}

/** Test hook: clear remembered session-created and deleted blueprints. */
export function clearRememberedCreatedBlueprintsForTests(): void {
  sessionCreatedBlueprints.clear();
  sessionDeletedBlueprints.clear();
}

const useListBlueprints = () => {
  const { blueprintService } = useServiceContext();
  const queryClient = useQueryClient();

  const query = useQuery<BlueprintReference[]>({
    queryKey: [useListBlueprintsName],
    queryFn: async () => {
      const svc = requireBlueprintService(blueprintService);
      const now = Date.now();
      for (const [id, entry] of sessionCreatedBlueprints.entries()) {
        if (isExpired(entry, now)) sessionCreatedBlueprints.delete(id);
      }
      for (const [id, entry] of sessionDeletedBlueprints.entries()) {
        if (isExpired(entry, now)) sessionDeletedBlueprints.delete(id);
      }
      const fetched = (await svc.list()).filter(
        (bp) => !sessionDeletedBlueprints.has(bp.externalId)
      );

      const missingRemembered: BlueprintReference[] = [];
      for (const entry of sessionCreatedBlueprints.values()) {
        if (
          !sessionDeletedBlueprints.has(entry.ref.externalId) &&
          !fetched.some((bp) => bp.externalId === entry.ref.externalId)
        ) {
          missingRemembered.push(entry.ref);
        }
      }

      const mergedList =
        missingRemembered.length > 0 ? [...missingRemembered, ...fetched] : fetched;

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
