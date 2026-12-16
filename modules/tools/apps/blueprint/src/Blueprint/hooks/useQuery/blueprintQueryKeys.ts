export const useListBlueprintsName = "listBlueprints";

export const useFetchBlueprintDefinitionName = "fetchBlueprintDefinition";

export const getFetchBlueprintDefinitionQueryKey = (externalId: string) =>
  [useFetchBlueprintDefinitionName, externalId] as const;
