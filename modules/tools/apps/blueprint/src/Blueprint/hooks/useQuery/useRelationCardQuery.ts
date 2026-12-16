import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import {
  type DmsInstance,
  type RelationQueryResult,
  queryReverseRelations,
} from "@/Blueprint/utils/relation-query";
import {
  RELATION_REVERSE_STALE_MS,
  buildRelationReverseQueryKey,
} from "@/Blueprint/utils/relation-query-cache";
import { withAnnotationFetchLock } from "@/ornate/shapes/file-url/cdf";
import { useQuery } from "@tanstack/react-query";

export interface ViewReference {
  space: string;
  externalId: string;
  version: string;
}

function instancesFromRelationQueryData(
  data: RelationQueryResult | DmsInstance[] | undefined
): DmsInstance[] {
  if (!data) return [];
  if (Array.isArray(data)) return data;
  return (data.instances ?? []) as DmsInstance[];
}

/**
 * Hook to fetch and cache related instances for relation card display.
 * Shares React Query cache with rule eval / RelationBadgeOverlay prefetch.
 * Cache entries are RelationQueryResult objects (not bare instance arrays).
 */
export function useRelationCardQuery(
  assetSpace: string,
  assetExternalId: string,
  relationView: ViewReference | undefined,
  relationLinkProperty: string | undefined,
  enabled = true
) {
  const { client } = useServiceContext();

  return useQuery<RelationQueryResult | DmsInstance[], Error, DmsInstance[]>({
    queryKey:
      relationView && relationLinkProperty
        ? buildRelationReverseQueryKey(
            { space: assetSpace, externalId: assetExternalId },
            relationView,
            relationLinkProperty
          )
        : ["relation-reverse", "disabled"],
    queryFn: async () => {
      if (!relationView || !relationLinkProperty || !client) {
        return { instances: [] };
      }

      const result = await withAnnotationFetchLock(() =>
        queryReverseRelations(
          client,
          { space: assetSpace, externalId: assetExternalId },
          {
            space: relationView.space,
            externalId: relationView.externalId,
            version: relationView.version,
          },
          relationLinkProperty
        )
      );

      if (result.error) {
        throw new Error(result.error.message);
      }

      return result;
    },
    select: instancesFromRelationQueryData,
    enabled: enabled && !!relationView && !!relationLinkProperty && !!client,
    staleTime: RELATION_REVERSE_STALE_MS,
    gcTime: 5 * 60 * 1000,
  });
}
