import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { useQuery } from "@tanstack/react-query";

export function useShapeCommentsQuery(
  blueprintExternalId: string | undefined,
  shapeId: string | null,
  enabled: boolean
) {
  const { blueprintService } = useServiceContext();

  const listKey = shapeId === null ? BLUEPRINT_LEVEL_COMMENT_MAP_KEY : shapeId;

  return useQuery({
    queryKey: ["shape-comments", blueprintExternalId ?? "", listKey],
    enabled: Boolean(enabled && blueprintExternalId && blueprintService),
    staleTime: 60_000,
    queryFn: () => blueprintService!.loadCommentsForShape(blueprintExternalId!, shapeId),
  });
}
