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

  it("applySaveBlueprintCacheUpdates sets the list and definition time to the save time", async () => {
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      reference: listRefs[0],
    });

    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      { savedAt: 999 }
    );

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].lastOpened).toBe(999);
    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.lastOpened).toBe(999);
    expect(cached?.reference.lastOpened).toBe(999);
  });

  it("applySaveBlueprintCacheUpdates cancels a definition fetch in flight before it writes", async () => {
    const order: string[] = [];
    vi.spyOn(queryClient, "cancelQueries").mockImplementation(async () => {
      order.push("cancel");
    });
    const setSpy = vi.spyOn(queryClient, "setQueryData");
    setSpy.mockImplementation(((key: unknown[]) => {
      if (String(key[0]) !== String(useListBlueprintsName)) order.push("set-definition");
      return undefined;
    }) as never);
    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1" }),
      { savedAt: 1 }
    );
    expect(queryClient.cancelQueries).toHaveBeenCalledWith({
      queryKey: getFetchBlueprintDefinitionQueryKey("bp-1"),
    });
    expect(order.indexOf("cancel")).toBeGreaterThanOrEqual(0);
    expect(order.indexOf("cancel")).toBeLessThan(order.indexOf("set-definition"));
  });

  it("applySaveBlueprintCacheUpdates never moves the list time backwards", async () => {
    queryClient.setQueryData([useListBlueprintsName], [{ ...listRefs[0], lastOpened: 5_000 }]);

    await applySaveBlueprintCacheUpdates(
      queryClient,
      makeBlueprintDefinition({ externalId: "bp-1", lastOpened: 100 }),
      { savedAt: 100 }
    );

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].lastOpened).toBe(5_000);
  });

  it("applyAccessCacheUpdates patches list and definition cache", async () => {
    const definition = makeBlueprintDefinition({ externalId: "bp-1", accessRights: [] });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition,
      reference: listRefs[0],
    });

    await applyAccessCacheUpdates(queryClient, {
      externalId: "bp-1",
      accessType: "PRIVATE",
      accessRights: [{ email: "u@test.com", access: "WRITE" }],
    });

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].accessType).toBe("PRIVATE");

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.accessType).toBe("PRIVATE");
    expect(cached?.reference.accessType).toBe("PRIVATE");
  });

  it("applySaveBlueprintCacheUpdates merges saved definition into cache", async () => {
    const previous = makeBlueprintDefinition({
      externalId: "bp-1",
      ornateShapes: [{ className: "Rect", attrs: { id: "s1" }, children: [] }],
      ruleGroups: [{ id: "rg-old", name: "Old", rules: [] }],
    });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: previous,
      reference: listRefs[0],
    });

    const saved = makeBlueprintDefinition({
      externalId: "bp-1",
      name: "Saved name",
      ruleGroups: [{ id: "rg-new", name: "New", rules: [] }],
      ornateShapes: [],
    });

    await applySaveBlueprintCacheUpdates(queryClient, saved);

    const list = queryClient.getQueryData<BlueprintReference[]>([useListBlueprintsName]);
    expect(list?.[0].name).toBe("Saved name");

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.name).toBe("Saved name");
    expect(cached?.definition.ruleGroups).toEqual(saved.ruleGroups);
    // A saved empty canvas (everything deleted) must not bring the old shapes back.
    expect(cached?.definition.ornateShapes).toEqual([]);
  });

  it("applySaveBlueprintCacheUpdates keeps cached shapes when the save carries none", async () => {
    const previous = makeBlueprintDefinition({
      externalId: "bp-1",
      ornateShapes: [{ className: "Rect", attrs: { id: "s1" }, children: [] }],
    });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: previous,
      reference: listRefs[0],
    });
    const saved = {
      ...makeBlueprintDefinition({ externalId: "bp-1", name: "Renamed" }),
      ornateShapes: undefined,
    } as unknown as BlueprintDefinition;

    await applySaveBlueprintCacheUpdates(queryClient, saved);

    const cached = queryClient.getQueryData<{ definition: BlueprintDefinition }>(
      getFetchBlueprintDefinitionQueryKey("bp-1")
    );
    expect(cached?.definition.ornateShapes).toEqual(previous.ornateShapes);
  });

  it("applySaveBlueprintCacheUpdates seeds definition cache when no prior entry exists", async () => {
    const saved = makeBlueprintDefinition({
      externalId: "bp-new",
      name: "Fresh",
      ornateShapes: [{ className: "Rect", attrs: { id: "s1" }, children: [] }],
      shapeRuleGroups: {},
    });

    await applySaveBlueprintCacheUpdates(queryClient, saved);

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-new"));
    expect(cached?.definition.name).toBe("Fresh");
    expect(cached?.reference.externalId).toBe("bp-new");
  });

  it("applySaveBlueprintCacheUpdates uses fallback user for createdBy when missing", async () => {
    const saved = {
      externalId: "bp-new",
      name: "Fresh",
      ornateShapes: [],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    await applySaveBlueprintCacheUpdates(queryClient, saved, {
      fallbackCreatedBy: {
        role: "editor",
        email: "creator@test.com",
        uid: "creator@test.com",
        cdfUserExternalId: "creator@test.com",
      },
    });

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
      reference: BlueprintReference;
    }>(getFetchBlueprintDefinitionQueryKey("bp-new"));
    expect(cached?.reference.createdBy.email).toBe("creator@test.com");
  });

  it("applySaveBlueprintCacheUpdates preserves empty shapeRuleGroups from saved payload", async () => {
    const previous = makeBlueprintDefinition({
      externalId: "bp-1",
      shapeRuleGroups: { "shape-1": ["rg-1"] },
    });
    queryClient.setQueryData(getFetchBlueprintDefinitionQueryKey("bp-1"), {
      definition: previous,
      reference: listRefs[0],
    });

    const saved = makeBlueprintDefinition({
      externalId: "bp-1",
      shapeRuleGroups: {},
      ornateShapes: [{ className: "Rect", attrs: { id: "s2" }, children: [] }],
    });

    await applySaveBlueprintCacheUpdates(queryClient, saved);

    const cached = queryClient.getQueryData<{
      definition: BlueprintDefinition;
    }>(getFetchBlueprintDefinitionQueryKey("bp-1"));
    expect(cached?.definition.shapeRuleGroups).toEqual({});
  });

  it("applyAccessCacheUpdates no-ops definition cache when entry is missing", async () => {
    await applyAccessCacheUpdates(queryClient, {
      externalId: "missing-bp",
      accessType: "PRIVATE",
      accessRights: [],
    });
    expect(
      queryClient.getQueryData(getFetchBlueprintDefinitionQueryKey("missing-bp"))
    ).toBeUndefined();
  });
});
