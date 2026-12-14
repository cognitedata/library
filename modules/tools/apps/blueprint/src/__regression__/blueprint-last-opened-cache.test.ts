/**
 * REGRESSION: the homepage "Last edited" order must not reshuffle when a blueprint is only opened.
 *
 * The list used to be patched optimistically with "opened now" on open/leave, and the next DMS
 * refresh undid it. Only saves and renames move a row now, and a stale list refetch can't move it back.
 */

import { applySaveBlueprintCacheUpdates } from "@/Blueprint/hooks/useMutation/saveBlueprintCacheUpdates";
import { useListBlueprintsName } from "@/Blueprint/hooks/useQuery/blueprintQueryKeys";
import type { BlueprintReference } from "@/Blueprint/typings";
import { makeBlueprintDefinition } from "@/test-utils";
import { QueryClient } from "@tanstack/react-query";
import { describe, expect, it } from "vitest";

const viewerUser = { email: "user@test.com", role: "viewer" as const };

function listRef(id: string, lastOpened: number): BlueprintReference {
  return { externalId: id, name: id, lastOpened, createdBy: viewerUser };
}

function newestFirst(queryClient: QueryClient): string[] {
  const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]) ?? [];
  return [...list].sort((a, b) => b.lastOpened - a.lastOpened).map((bp) => bp.externalId);
}

describe("blueprint last edited list cache", () => {
  it("a save that wrote nothing keeps the list order", async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    queryClient.setQueryData<BlueprintReference[]>(
      [useListBlueprintsName],
      [listRef("bp-a", 100), listRef("bp-b", 200)]
    );

    // The service reports the loaded time when it skips the upsert.
    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-a", lastOpened: 100 }),
      { savedAt: 100 }
    );

    expect(newestFirst(queryClient)).toEqual(["bp-b", "bp-a"]);
  });

  it("a real save moves that blueprint to the top", async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    queryClient.setQueryData<BlueprintReference[]>(
      [useListBlueprintsName],
      [listRef("bp-a", 100), listRef("bp-b", 200)]
    );

    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-a", lastOpened: 100 }),
      { savedAt: 9_999 }
    );

    expect(newestFirst(queryClient)).toEqual(["bp-a", "bp-b"]);
  });
});
