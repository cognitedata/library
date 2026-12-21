import type { BlueprintReference } from "@/Blueprint/typings";
import type { QueryClient, QueryKey } from "@tanstack/react-query";

export type OptimisticListRemovalContext = {
  removed?: { ref: BlueprintReference; index: number };
  name?: string;
};

/**
 * Takes a row out of a cached blueprint list (Delete, Restore, Delete permanently);
 * the returned context puts it back on error.
 */
export async function optimisticallyRemoveFromBlueprintList(
  queryClient: QueryClient,
  listQueryKey: QueryKey,
  id: string
): Promise<OptimisticListRemovalContext> {
  if (queryClient.getQueryData(listQueryKey) !== undefined) {
    await queryClient.cancelQueries({ queryKey: listQueryKey });
  }
  const previous = queryClient.getQueryData<BlueprintReference[]>(listQueryKey);
  const index = previous?.findIndex((bp) => bp.externalId === id) ?? -1;
  const removed = previous && index >= 0 ? { ref: previous[index], index } : undefined;
  if (removed) {
    queryClient.setQueryData<BlueprintReference[]>(listQueryKey, (prev) =>
      prev?.filter((bp) => bp.externalId !== id)
    );
  }
  return { removed, name: removed?.ref.name };
}

/** Puts back only the removed row: other mutations may have changed the list since. */
export function restoreRemovedToBlueprintList(
  queryClient: QueryClient,
  listQueryKey: QueryKey,
  id: string,
  context: OptimisticListRemovalContext | undefined
): void {
  const removed = context?.removed;
  const current = queryClient.getQueryData<BlueprintReference[]>(listQueryKey);
  if (removed && current) {
    if (!current.some((bp) => bp.externalId === id)) {
      const next = [...current];
      next.splice(Math.min(removed.index, next.length), 0, removed.ref);
      queryClient.setQueryData<BlueprintReference[]>(listQueryKey, next);
    }
  } else {
    void queryClient.invalidateQueries({ queryKey: listQueryKey });
  }
}

/** Patches a cached list, invalidates it, and re-applies the patch to survive DMS lag. */
export async function patchListAndInvalidate(
  queryClient: QueryClient,
  listQueryKey: QueryKey,
  updater: (old: BlueprintReference[] | undefined) => BlueprintReference[] | undefined
): Promise<void> {
  queryClient.setQueryData(listQueryKey, updater);
  await queryClient.invalidateQueries({ queryKey: listQueryKey });
  queryClient.setQueryData(listQueryKey, updater);
}
