import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useQuery } from "@tanstack/react-query";

export function useActivityFeedQuery(blueprintExternalIds: string[], enabled: boolean) {
  const { blueprintService } = useServiceContext();
  const sortedIds = [...blueprintExternalIds].sort().join("|");

  return useQuery({
    queryKey: ["activity-feed-comments", sortedIds],
    enabled: Boolean(enabled && blueprintExternalIds.length && blueprintService),
    staleTime: 60_000,
    queryFn: () => {
      const since = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);
      return blueprintService!.loadRecentCommentsForBlueprints(blueprintExternalIds, since);
    },
  });
}
