import { recordBlueprintNetworkShapeCounts } from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import {
  getFetchBlueprintDefinitionQueryKey,
  useFetchBlueprintDefinitionName,
} from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import {
  BLUEPRINT_QUERY_STALE_TIME,
  requireBlueprintService,
} from "@/Blueprint/hooks/useQuery/queryUtils";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { BlueprintInRecentlyDeletedError } from "@/Blueprint/service/cdf-error-utils";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { normalizeAsLoaded } from "@/Blueprint/utils/blueprint-load-normalize";
import { collectCanvasTsExternalIds } from "@/Blueprint/utils/canvas-timeseries-ids";
import {
  type DraftNotice,
  type RestoreInfo,
  applyPendingDrafts,
  buildDraftScope,
} from "@/Blueprint/utils/pending-save/draft-adopt";
import { getDraftStore } from "@/Blueprint/utils/pending-save/draft-store";
import { markMissingBlueprint } from "@/Blueprint/utils/pending-save/missing-blueprint";
import { flattenOrnateExport } from "@/ornate/ornate";
import { loadRuleViewKinds } from "@/utils/cdf/data-sources/catalog";
import { createLogger } from "@/utils/logger";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { createContext, useCallback, useContext } from "react";

const log = createLogger("blueprint-load");

/**
 * The definition as the app keeps it (`normalizeAsLoaded`), before anything reads assignments:
 * order is the position, tags lost before tags were saved are recovered and every linked shape's
 * assignments are derived from the groups' scope. The scope needs the kind of every rule view; when
 * those can't be read the stored assignments are used as loaded (the page derives them again once
 * the kinds are known).
 */
async function asLoaded(
  client: Parameters<typeof loadRuleViewKinds>[0] | undefined,
  definition: BlueprintDefinition
): Promise<void> {
  let kinds: Awaited<ReturnType<typeof loadRuleViewKinds>> | null = null;
  if (client) {
    try {
      kinds = await loadRuleViewKinds(client, definition.ruleGroups);
    } catch (error) {
      log.warn("Couldn't read the rule views; rule assignments are used as saved", error);
    }
  }
  const normalized = normalizeAsLoaded(definition, kinds);
  if (normalized.repaired.length > 0) {
    log.info(
      `Recovered the scope of ${normalized.repaired.length} rule group(s) from their assignments`
    );
  }
  definition.ruleGroups = normalized.definition.ruleGroups;
  definition.ruleBundles = normalized.definition.ruleBundles;
  definition.shapeRuleGroups = normalized.definition.shapeRuleGroups;
}

/** The route has already fetched this definition before mounting the editable page. */
export const LoadedBlueprintRouteContext = createContext<string | null>(null);

export { getFetchBlueprintDefinitionQueryKey, useFetchBlueprintDefinitionName };

function isSyntheticBlueprintError(e: unknown): boolean {
  const any = e as { status?: number; message?: string } | null | undefined;
  return (
    any?.status === 400 || any?.status === 404 || any?.message?.includes("does not exist") === true
  );
}

export type FetchedBlueprintDefinition = {
  definition: BlueprintDefinition;
  reference: BlueprintReference;
  /** Set when unsaved changes of an earlier page load were merged into `definition`. */
  restore?: RestoreInfo;
  /** Set when such changes exist but were not restored. */
  draftNotice?: DraftNotice;
};

const useFetchBlueprintDefinition = (
  externalId: string,
  options?: { canEditAppRole?: boolean }
) => {
  const { blueprintService, user, client } = useServiceContext();
  const queryClient = useQueryClient();
  const canEditAppRole = options?.canEditAppRole === true;
  const loadedByRoute = useContext(LoadedBlueprintRouteContext) === externalId;

  const query = useQuery({
    queryKey: getFetchBlueprintDefinitionQueryKey(externalId),
    queryFn: async (): Promise<FetchedBlueprintDefinition> => {
      const svc = requireBlueprintService(blueprintService);
      const scope = buildDraftScope(client, user);
      /** Re-applies the unsaved changes an earlier page load left behind (see pending-save/). */
      const withDrafts = async (loaded: {
        definition: BlueprintDefinition;
        reference: BlueprintReference;
      }): Promise<FetchedBlueprintDefinition> => {
        const store = getDraftStore();
        if (!scope || !store.enabled) return loaded;
        const adopted = await applyPendingDrafts({
          store,
          scope,
          loaded,
          canRestore: canEditAppRole && svc.getAccessRights(loaded.reference) === "WRITE",
          ...(client ? { kindsFor: (groups) => loadRuleViewKinds(client, groups) } : {}),
        });
        return {
          definition: adopted.definition,
          reference: loaded.reference,
          ...(adopted.restore ? { restore: adopted.restore } : {}),
          ...(adopted.notice ? { draftNotice: adopted.notice } : {}),
        };
      };
      try {
        const loaded = await svc.load(externalId);
        await asLoaded(client, loaded.definition);
        const result = await withDrafts(loaded);
        // Counts come from what the canvas will hold (restored edits included), so a restored
        // deletion is not mistaken for an incomplete load by the save guards.
        const ornate = result.definition.ornateShapes ?? [];
        const tsCount = collectCanvasTsExternalIds(ornate).size;
        const flatShapeCount = flattenOrnateExport(ornate).length;
        recordBlueprintNetworkShapeCounts(externalId, { tsCount, flatShapeCount });
        return result.restore || result.draftNotice ? result : loaded;
      } catch (error: unknown) {
        if (isSyntheticBlueprintError(error)) {
          // A blueprint that doesn't exist yet is about to be created by the current user —
          // declare them the owner immediately so createdBy is never "unknown".
          const owner = user ?? { email: "unknown", role: "viewer" as const };
          const placeholder = {
            definition: {
              externalId,
              name: "Untitled Blueprint",
              createdBy: owner,
              lastOpened: 0,
              nonPDFFiles: [],
              ornateShapes: [],
              timeSeriesTags: [],
              ruleGroups: [],
              ruleBundles: [],
              shapeRuleGroups: {},
            },
            reference: {
              externalId,
              name: "Untitled Blueprint",
              lastOpened: 0,
              createdBy: owner,
              accessRights: [],
            },
          };
          markMissingBlueprint(placeholder.definition);
          const result = await withDrafts(placeholder);
          if (result.restore) {
            const ornate = result.definition.ornateShapes ?? [];
            recordBlueprintNetworkShapeCounts(externalId, {
              tsCount: collectCanvasTsExternalIds(ornate).size,
              flatShapeCount: flattenOrnateExport(ornate).length,
            });
          }
          return result.restore || result.draftNotice ? result : placeholder;
        }
        throw error;
      }
    },
    enabled: Boolean(externalId && blueprintService),
    staleTime: BLUEPRINT_QUERY_STALE_TIME,
    gcTime: 30 * 60 * 1000,
    refetchOnMount: loadedByRoute ? false : "always",
    retryOnMount: !loadedByRoute,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: (failureCount, error) => {
      if (isSyntheticBlueprintError(error) || error instanceof BlueprintInRecentlyDeletedError) {
        return false;
      }
      const status =
        error && typeof error === "object" && "status" in error
          ? (error as { status?: number }).status
          : undefined;
      if (status === 400 || status === 404) {
        return false;
      }
      if (status === 429 && failureCount < 8) {
        return true;
      }
      if ((status === 503 || status === 502) && failureCount < 5) {
        return true;
      }
      return failureCount < 2;
    },
    retryDelay: (attemptIndex) => Math.min(1000 * 2 ** attemptIndex, 30_000),
  });

  const refetch = useCallback(async () => {
    await queryClient.refetchQueries({ queryKey: getFetchBlueprintDefinitionQueryKey(externalId) });
  }, [queryClient, externalId]);

  return {
    data: query.data,
    isLoading: query.isLoading,
    isFetching: query.isFetching,
    isPending: query.isLoading,
    isSuccess: query.isSuccess,
    isFetchedAfterMount: query.isFetchedAfterMount,
    isError: query.isError,
    error: query.error as Error | undefined,
    dataUpdatedAt: query.dataUpdatedAt,
    refetch,
  };
};

export default useFetchBlueprintDefinition;
