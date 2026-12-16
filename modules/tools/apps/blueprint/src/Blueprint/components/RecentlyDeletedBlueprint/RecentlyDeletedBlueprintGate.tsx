import { RecentlyDeletedBlueprintNotice } from "@/Blueprint/components/RecentlyDeletedBlueprint/RecentlyDeletedBlueprintNotice";
import { useBlueprintArchivedState } from "@/Blueprint/hooks/useQuery/useBlueprintArchivedStateQuery";
import { LoadedBlueprintRouteContext } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import { BlueprintLoadingOverlay } from "@/Blueprint/pages/BlueprintLoadingOverlay";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { ReactNode } from "react";

/**
 * Wraps the blueprint page. A link to a blueprint in Recently deleted shows a notice instead of the
 * page, so it can never be edited or saved. Only the blueprint's deleted flag is read first; the page
 * (and its full load) mounts once it is known the blueprint is not deleted. If the flag can't be read,
 * the page opens and reports its own errors. While the blueprint service isn't ready the check can't
 * run yet, so the loading overlay stays up instead of the page mounting for a moment.
 */
export function RecentlyDeletedBlueprintGate({
  blueprintId,
  children,
}: {
  blueprintId: string | null;
  children: ReactNode;
}) {
  const { blueprintService } = useServiceContext();
  const state = useBlueprintArchivedState(blueprintId);
  if (!blueprintId) return <>{children}</>;
  if (!blueprintService) {
    return <BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={0} />;
  }
  // Until this open's check has answered, a cached answer from an earlier open can't be trusted.
  if (state.fetchStatus === "fetching" && !state.isFetchedAfterMount) {
    return <BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={0} />;
  }
  if (state.data?.archived) {
    return <RecentlyDeletedBlueprintNotice blueprint={state.data.blueprint} />;
  }
  return (
    <LoadedBlueprintRouteContext.Provider value={blueprintId}>
      {children}
    </LoadedBlueprintRouteContext.Provider>
  );
}
