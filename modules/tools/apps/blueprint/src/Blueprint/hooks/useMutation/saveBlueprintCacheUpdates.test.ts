import { getFetchBlueprintDefinitionQueryKey } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeUser } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  applyAccessCacheUpdates,
  applySaveBlueprintCacheUpdates,
} from "./saveBlueprintCacheUpdates";

describe("saveBlueprintCacheUpdates", () => {
  let queryClient: QueryClient;
  const listRefs: BlueprintReference[] = [
    {
      externalId: "bp-1",
      name: "Old name",
      lastOpened: 100,
      createdBy: makeUser(),
      accessRights: [],
    },
  ];

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    queryClient.setQueryData([useListBlueprintsName], listRefs);
  });

  it("sets list and definition time to save time without moving backwards", async () => {
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      reference: listRefs[0],
    });
    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      { savedAt: 999 }
    );
    expect(
      queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName])?.[0].lastOpened
    ).toBe(999);
    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.lastOpened).toBe(999);

    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      { savedAt: 100 }
    );
    expect(
      queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName])?.[0].lastOpened
    ).toBe(999);
  });

  it("cancels in-flight definition fetches before writing and patches access updates", async () => {
    const cancelSpy = vi.spyOn(queryClient, "cancelQueries");
    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1" }),
      { savedAt: 1 }
    );
    expect(cancelSpy).toHaveBeenCalledWith({
      queryKey: getFetchBlueprintDefinitionQueryKey("bp-1"),
    });

    await applyAccessCacheUpdates(queryClient, {
      externalId: "bp-1",
      accessType: "PRIVATE",
      accessRights: [{ email: "u@test.com", access: "WRITE" }],
    });
    expect(
      queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName])?.[0].accessType
    ).toBe("PRIVATE");
  });
});
