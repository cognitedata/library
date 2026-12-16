import { recordBlueprintNetworkShapeCountsFromOrnate } from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import {
  getFetchBlueprintDefinitionQueryKey,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { resolveCreatedByUser } from "@/Blueprint/service/blueprint-dms-helpers";
import type {
  AccessRight,
  AccessType,
  BlueprintDefinition,
  BlueprintReference,
  User,
} from "@/Blueprint/typings";
import { visibilityAccessFields } from "@/Blueprint/utils/resolve-visibility";
import type { QueryClient } from "@tanstack/react-query";

/** Rule-graph fields that must survive post-save cache refresh (AI create, import, manual editor). */
function mergeSavedDefinitionIntoCache(
  previous: BlueprintDefinition | undefined,
  saved: BlueprintDefinition
): BlueprintDefinition {
  return {
    ...(previous ?? saved),
    ...saved,
    externalId: saved.externalId,
    name: saved.name,
    ...visibilityAccessFields(saved),
    accessRights: saved.accessRights ?? previous?.accessRights,
    ruleGroups: saved.ruleGroups,
    ruleBundles: saved.ruleBundles,
    shapeRuleGroups: saved.shapeRuleGroups,
    // An empty list is a saved empty canvas, not "shapes not included".
    ornateShapes: saved.ornateShapes ?? previous?.ornateShapes ?? [],
    defaultStyleAttributesByOrnateShapeId:
      saved.defaultStyleAttributesByOrnateShapeId ??
      previous?.defaultStyleAttributesByOrnateShapeId,
  };
}

function patchBlueprintReferenceAccess(
  reference: BlueprintReference,
  patch: {
    accessRights?: AccessRight[];
    accessType?: AccessType;
  }
): BlueprintReference {
  return {
    ...reference,
    accessRights: patch.accessRights ?? reference.accessRights,
    ...(patch.accessType !== undefined
      ? visibilityAccessFields({ accessType: patch.accessType })
      : {}),
  };
}

/** Post-share React Query cache updates so visibility/accessRights survive refetch + autosave. */
export async function applyAccessCacheUpdates(
  queryClient: QueryClient,
  variables: {
    externalId: string;
    accessRights?: AccessRight[];
    accessType?: AccessType;
  }
): Promise<void> {
  const updateList = (old: BlueprintReference[] | undefined) =>
    old?.map((bp) =>
      bp.externalId === variables.externalId ? patchBlueprintReferenceAccess(bp, variables) : bp
    );

  queryClient.setQueryData([useListBlueprintsName], updateList);
  await queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
  queryClient.setQueryData([useListBlueprintsName], updateList);

  queryClient.setQueryData(
    getFetchBlueprintDefinitionQueryKey(variables.externalId),
    (old: { definition: BlueprintDefinition; reference: BlueprintReference } | undefined) => {
      if (!old) return old;
      const definition: BlueprintDefinition = {
        ...old.definition,
        accessRights: variables.accessRights ?? old.definition.accessRights,
        ...(variables.accessType !== undefined
          ? visibilityAccessFields({ accessType: variables.accessType })
          : {}),
      };
      const reference = patchBlueprintReferenceAccess(old.reference, variables);
      return { definition, reference };
    }
  );
  await queryClient.invalidateQueries({
    queryKey: getFetchBlueprintDefinitionQueryKey(variables.externalId),
    refetchType: "none",
  });
}

/**
 * Post-save React Query cache updates (survives DMS eventual consistency on list + definition).
 * `savedAt` is the time the save actually wrote; the "Last edited" time only ever moves forward,
 * so a save that wrote nothing cannot reorder the list.
 */
export async function applySaveBlueprintCacheUpdates(
  queryClient: QueryClient,
  variables: BlueprintDefinition,
  options?: { fallbackCreatedBy?: User; savedAt?: number }
): Promise<void> {
  const savedAt = options?.savedAt ?? variables.lastOpened ?? 0;
  const latest = (cached: number | undefined) => Math.max(cached ?? 0, savedAt);

  // Sync network-shape baseline BEFORE setQueryData — the load effect's poisoned-cache guard
  // compares cache flat count to this baseline. After a delete+save the saved export is
  // legitimately smaller; without updating the baseline, setQueryData triggers a false refetch
  // that reloads stale DMS shapes onto the canvas (see blueprint-rename-cache regression).
  const ornate = variables.ornateShapes ?? [];
  recordBlueprintNetworkShapeCountsFromOrnate(variables.externalId, ornate);

  const updateListName = (old: BlueprintReference[] | undefined) =>
    old?.map((bp) =>
      bp.externalId === variables.externalId
        ? {
            ...bp,
            name: variables.name,
            lastOpened: latest(bp.lastOpened),
            ...visibilityAccessFields(variables),
            accessRights: variables.accessRights ?? bp.accessRights,
          }
        : bp
    );

  queryClient.setQueryData([useListBlueprintsName], updateListName);
  await queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
  queryClient.setQueryData([useListBlueprintsName], updateListName);

  // A definition fetch still in flight started before this save: its answer would overwrite the
  // saved graph (and bring back what the save removed).
  await queryClient.cancelQueries({
    queryKey: getFetchBlueprintDefinitionQueryKey(variables.externalId),
  });
  queryClient.setQueryData(
    getFetchBlueprintDefinitionQueryKey(variables.externalId),
    (old: { definition: BlueprintDefinition; reference: BlueprintReference } | undefined) => {
      const definition = {
        ...mergeSavedDefinitionIntoCache(old?.definition, variables),
        lastOpened: latest(old?.definition.lastOpened),
      };
      const reference = old?.reference
        ? {
            ...old.reference,
            name: variables.name,
            lastOpened: latest(old.reference.lastOpened),
            ...visibilityAccessFields(variables),
            accessRights: variables.accessRights ?? old.reference.accessRights,
          }
        : {
            externalId: variables.externalId,
            name: variables.name,
            lastOpened: savedAt,
            createdBy: resolveCreatedByUser(
              variables.createdBy,
              undefined,
              options?.fallbackCreatedBy
            ),
            accessRights: variables.accessRights ?? [],
            ...visibilityAccessFields(variables),
          };
      return { definition, reference };
    }
  );
  await queryClient.invalidateQueries({
    queryKey: getFetchBlueprintDefinitionQueryKey(variables.externalId),
    refetchType: "none",
  });
}
