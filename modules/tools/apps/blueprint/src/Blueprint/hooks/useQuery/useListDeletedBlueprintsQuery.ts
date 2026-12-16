import {
  BLUEPRINT_QUERY_STALE_TIME,
  requireBlueprintService,
} from "@/Blueprint/hooks/useQuery/queryUtils";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintReference } from "@/Blueprint/typings";
import { type QueryClient, useQuery } from "@tanstack/react-query";

export const useListDeletedBlueprintsName = "listDeletedBlueprints";

const REGISTRY_TTL_MS = 60_000;

type RememberedEntry = {
  rememberedAt: number;
  /** The restore or permanent delete is still running: kept until it settles, whatever its age. */
  pending: boolean;
};

/** Deleted this session: shown even when a lagging list fetch does not have it yet. */
const sessionDeleted = new Map<string, RememberedEntry & { ref: BlueprintReference }>();
/** Restored or deleted permanently this session: left out of lagging list fetches. */
const sessionLeftRecentlyDeleted = new Map<string, RememberedEntry>();

const isExpired = (entry: RememberedEntry, now: number) =>
  !entry.pending && now - entry.rememberedAt > REGISTRY_TTL_MS;

export function rememberRecentlyDeletedBlueprint(ref: BlueprintReference): void {
  sessionLeftRecentlyDeleted.delete(ref.externalId);
  sessionDeleted.set(ref.externalId, { ref, rememberedAt: Date.now(), pending: false });
}

export function rememberLeftRecentlyDeleted(
  externalId: string,
  options?: { pending?: boolean }
): void {
  sessionDeleted.delete(externalId);
  sessionLeftRecentlyDeleted.set(externalId, {
    rememberedAt: Date.now(),
    pending: options?.pending === true,
  });
}

export function forgetLeftRecentlyDeleted(externalId: string): void {
  sessionLeftRecentlyDeleted.delete(externalId);
}

/** Test hook: clear what this session remembers about Recently deleted. */
export function clearRememberedRecentlyDeletedForTests(): void {
  sessionDeleted.clear();
  sessionLeftRecentlyDeleted.clear();
}

export type RecentlyDeletedMutationContext = {
  removed?: { ref: BlueprintReference; index: number };
  name?: string;
};

/** Takes a row out of the cached list (Restore, Delete permanently); the context puts it back. */
export async function removeFromRecentlyDeletedList(
  queryClient: QueryClient,
  id: string
): Promise<RecentlyDeletedMutationContext> {
  if (queryClient.getQueryData([useListDeletedBlueprintsName]) !== undefined) {
    await queryClient.cancelQueries({ queryKey: [useListDeletedBlueprintsName] });
  }
  const previous = queryClient.getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName]);
  const index = previous?.findIndex((bp) => bp.externalId === id) ?? -1;
  const removed = previous && index >= 0 ? { ref: previous[index], index } : undefined;
  if (removed) {
    queryClient.setQueryData<BlueprintReference[]>([useListDeletedBlueprintsName], (prev) =>
      prev?.filter((bp) => bp.externalId !== id)
    );
  }
  return { removed, name: removed?.ref.name };
}

/** Puts back only the removed row: other restores or deletes may have changed the list since. */
export function putBackInRecentlyDeletedList(
  queryClient: QueryClient,
  id: string,
  context: RecentlyDeletedMutationContext | undefined
): void {
  const removed = context?.removed;
  const current = queryClient.getQueryData<BlueprintReference[]>([useListDeletedBlueprintsName]);
  if (removed && current) {
    if (!current.some((bp) => bp.externalId === id)) {
      const next = [...current];
      next.splice(Math.min(removed.index, next.length), 0, removed.ref);
      queryClient.setQueryData<BlueprintReference[]>([useListDeletedBlueprintsName], next);
    }
  } else {
    void queryClient.invalidateQueries({ queryKey: [useListDeletedBlueprintsName] });
  }
}

/** Blueprints in Recently deleted; fetched only while `enabled` (the Home filter shows them). */
export function useListDeletedBlueprints(enabled: boolean) {
  const { blueprintService } = useServiceContext();

  return useQuery<BlueprintReference[]>({
    queryKey: [useListDeletedBlueprintsName],
    queryFn: async () => {
      const svc = requireBlueprintService(blueprintService);
      const now = Date.now();
      for (const [id, entry] of sessionDeleted) {
        if (isExpired(entry, now)) sessionDeleted.delete(id);
      }
      for (const [id, entry] of sessionLeftRecentlyDeleted) {
        if (isExpired(entry, now)) sessionLeftRecentlyDeleted.delete(id);
      }
      const fetched = (await svc.listRecentlyDeleted()).filter(
        (bp) => !sessionLeftRecentlyDeleted.has(bp.externalId)
      );
      const missing = [...sessionDeleted.values()]
        .map((entry) => entry.ref)
        .filter((ref) => !fetched.some((bp) => bp.externalId === ref.externalId));
      return missing.length > 0 ? [...missing, ...fetched] : fetched;
    },
    enabled: enabled && !!blueprintService,
    staleTime: BLUEPRINT_QUERY_STALE_TIME,
  });
}
