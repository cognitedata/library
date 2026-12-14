import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useQuery } from "@tanstack/react-query";

export const useBlueprintArchivedStateName = "blueprintArchivedState";

export function getBlueprintArchivedStateQueryKey(blueprintId: string) {
  return [useBlueprintArchivedStateName, blueprintId] as const;
}

/**
 * Whether a blueprint is in Recently deleted. This is a single small read, so a link to a deleted
 * blueprint is recognised before the page (and its full load) is mounted. It is asked on every
 * open and never retried: a failed check lets the page open and report its own errors.
 */
export function useBlueprintArchivedState(blueprintId: string | null) {
  const { blueprintService } = useServiceContext();
  return useQuery({
    queryKey: getBlueprintArchivedStateQueryKey(blueprintId ?? ""),
    queryFn: () => requireBlueprintService(blueprintService).getArchivedState(blueprintId ?? ""),
    enabled: Boolean(blueprintId && blueprintService),
    staleTime: 0,
    gcTime: 60_000,
    retry: false,
    refetchOnMount: "always",
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  });
}
