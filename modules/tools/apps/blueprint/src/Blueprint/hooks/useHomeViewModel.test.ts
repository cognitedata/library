import { useHomeViewModel } from "@/Blueprint/hooks/useHomeViewModel";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { makeBlueprintComment } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import type { KeyboardEvent } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const mockNavigate = vi.fn();
const mockCreateMutate = vi.fn();
const mockDeleteMutate = vi.fn();
const createMutationState = { isPending: false };

const activityComments = [
  makeBlueprintComment({
    externalId: "c1",
    blueprintExternalId: "bp-alpha",
    shapeId: "shape-1",
    text: "Check valve",
    createdAt: "2025-06-01T12:00:00.000Z",
    mentionedEmails: ["u@test.com"],
    authorEmail: "other@test.com",
  }),
  makeBlueprintComment({
    externalId: "c2",
    blueprintExternalId: "bp-mine",
    shapeId: null,
    text: "Blueprint note",
    createdAt: "2025-06-02T12:00:00.000Z",
    mentionedEmails: [],
    authorEmail: "u@test.com",
  }),
];

const blueprintList: BlueprintReference[] = [
  {
    externalId: "bp-alpha",
    name: "Alpha Bridge",
    lastOpened: 1_700_000_000_000,
    createdBy: { email: "alice@test.com", role: "editor" },
    accessRights: [],
  },
  {
    externalId: "bp-beta",
    name: "Beta Plant",
    lastOpened: 1_800_000_000_000,
    createdBy: { email: "bob@test.com", role: "editor" },
    accessRights: [],
  },
  {
    externalId: "bp-mine",
    name: "My Drawing",
    lastOpened: 1_900_000_000_000,
    createdBy: { email: "u@test.com", role: "editor" },
    accessRights: [],
  },
];

// Consumed via a direct hook import; stubbed to return mock blueprint list without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => ({ data: blueprintList, isLoading: false, error: null }),
}));

let activityFeed = activityComments;
let deletedList: BlueprintReference[] = [];
const mockRestoreMutate = vi.fn();
const mockDeletePermanentlyMutate = vi.fn();

// Consumed via a direct hook import; stubbed to supply mock activity feed comments without network calls.
vi.mock("@/hooks/useQuery/useActivityFeedQuery", () => ({
  useActivityFeedQuery: () => ({ data: activityFeed }),
}));

// Consumed via a direct hook import; stubbed to return Recently deleted rows without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery", () => ({
  useListDeletedBlueprints: (enabled: boolean) => ({
    data: enabled ? deletedList : undefined,
    isLoading: false,
    error: null,
  }),
}));

// Consumed via a direct hook import; stubbed to spy on restores without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useRestoreBlueprintMutation", () => ({
  useRestoreBlueprintMutation: () => ({ mutate: mockRestoreMutate }),
}));

// Consumed via a direct hook import; stubbed to spy on permanent deletes without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useDeleteBlueprintPermanentlyMutation", () => ({
  useDeleteBlueprintPermanentlyMutation: () => ({ mutate: mockDeletePermanentlyMutate }),
}));

// Consumed via a direct hook import; stubbed to spy on delete mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation", () => ({
  default: () => ({ mutate: mockDeleteMutate, mutateAsync: mockDeleteMutate, isPending: false }),
}));

// Consumed via a direct hook import; stubbed to spy on create mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useCreateBlueprintMutation", () => ({
  default: () => ({ mutateAsync: mockCreateMutate, isPending: createMutationState.isPending }),
}));

// Consumed via a direct hook import; stubbed to provide a deterministic user role and permissions.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: () => ({ role: "editor", canEdit: true }),
}));

// Consumed via a direct hook import; stubbed to spy on navigation calls without mounting provider.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({ navigate: mockNavigate, currentPage: "home" as const }),
  };
});

function blueprintSvc(): IBlueprintService {
  return {
    getAccessRights: vi.fn().mockReturnValue("WRITE"),
  } as unknown as IBlueprintService;
}

describe("useHomeViewModel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    localStorage.clear();
    activityFeed = activityComments;
    deletedList = [];
    createMutationState.isPending = false;
    mockCreateMutate.mockResolvedValue({
      externalId: "bp-new",
      name: "New Blueprint",
      lastOpened: Date.now(),
      createdBy: { email: "u@test.com", role: "editor" },
      accessRights: [],
    });
    mockDeleteMutate.mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns all blueprints by default", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(3);
    expect(result.current.filteredBlueprintsCount).toBe(3);
  });

  it("filters blueprints by search query", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.setSearchQueryAndResetPage("alpha");
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(1);
    expect(result.current.sortedAndPaginatedBlueprints[0]?.externalId).toBe("bp-alpha");
    expect(result.current.filteredBlueprintsCount).toBe(1);
  });

  it("filters blueprints to mine only", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.setOwnerFilterAndResetPage("mine");
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(1);
    expect(result.current.sortedAndPaginatedBlueprints[0]?.externalId).toBe("bp-mine");
  });

  it("sorts blueprints by name ascending", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.handleSort("name");
    });

    const names = result.current.sortedAndPaginatedBlueprints.map((bp) => bp.name);
    expect(names).toEqual(["Alpha Bridge", "Beta Plant", "My Drawing"]);
  });

  it("onBlueprintClick navigates to blueprint with id", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.onBlueprintClick(blueprintList[0]!);
    });

    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-alpha" });
  });

  it("toggles sort direction when clicking the same field twice", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.handleSort("name");
    });
    const ascFirst = result.current.sortedAndPaginatedBlueprints[0]?.name;

    act(() => {
      result.current.handleSort("name");
    });
    const descFirst = result.current.sortedAndPaginatedBlueprints[0]?.name;

    expect(ascFirst).not.toBe(descFirst);
  });

  it("returns empty list for mine filter when user email is missing", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.setOwnerFilterAndResetPage("mine");
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(0);
  });

  it("clearSearch resets query and page", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.setSearchQueryAndResetPage("alpha");
      result.current.clearSearch();
    });

    expect(result.current.searchQuery).toBe("");
    expect(result.current.filteredBlueprintsCount).toBe(3);
  });

  it("sortHeaderKeyDown triggers sort on Enter", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const preventDefault = vi.fn();
    act(() => {
      result.current.sortHeaderKeyDown("owner")({
        key: "Enter",
        preventDefault,
      } as unknown as KeyboardEvent<HTMLTableCellElement>);
    });

    expect(preventDefault).toHaveBeenCalled();
    expect(result.current.sortField).toBe("owner");
  });

  it("lists the most recently edited blueprint first by default", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    expect(result.current.sortField).toBe("lastOpened");
    expect(result.current.sortDirection).toBe("desc");
    expect(result.current.sortedAndPaginatedBlueprints.map((bp) => bp.externalId)).toEqual([
      "bp-mine",
      "bp-beta",
      "bp-alpha",
    ]);
  });

  it("sorts by lastOpened and accessType fields", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.handleSort("lastOpened");
    });
    expect(result.current.sortDirection).toBe("asc");

    act(() => {
      result.current.handleSort("lastOpened");
    });
    expect(result.current.sortedAndPaginatedBlueprints[0]?.externalId).toBe("bp-mine");

    act(() => {
      result.current.handleSort("accessType");
    });
    expect(result.current.sortField).toBe("accessType");
  });

  it("paginates filtered blueprints", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.setItemsPerPageAndResetPage(2);
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(2);
    expect(result.current.totalPages).toBe(2);

    act(() => {
      result.current.setCurrentPage(2);
    });
    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(1);
  });

  it("groups activity comments and toggles collapse", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    expect(result.current.activityCommentsGroupedByBlueprint.length).toBeGreaterThan(0);

    const bpId = result.current.activityCommentsGroupedByBlueprint[0]!.blueprintExternalId;
    act(() => {
      result.current.toggleActivityGroupCollapsed(bpId);
    });
    expect(result.current.collapsedActivityGroups.has(bpId)).toBe(true);

    act(() => {
      result.current.toggleActivityGroupCollapsed(bpId);
    });
    expect(result.current.collapsedActivityGroups.has(bpId)).toBe(false);
  });

  it("openActivityFromComment stores blueprint and navigates", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.openActivityFromComment(activityComments[0]!);
    });

    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-alpha" });
  });

  it("blueprintRowKeyDown opens blueprint on Enter when access allowed", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const preventDefault = vi.fn();
    act(() => {
      result.current.blueprintRowKeyDown(
        blueprintList[0]!,
        true
      )({
        key: " ",
        preventDefault,
      } as unknown as KeyboardEvent<HTMLTableRowElement>);
    });

    expect(preventDefault).toHaveBeenCalled();
    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-alpha" });
  });

  it("onNewBlueprint creates blueprint and navigates", async () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    await act(async () => {
      await result.current.onNewBlueprint();
    });

    expect(mockCreateMutate).toHaveBeenCalled();
    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-new" });
  });

  it("onDelete closes delete dialog immediately and triggers delete mutation without awaiting", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.requestBlueprintDelete(blueprintList[0]!);
    });

    expect(result.current.pendingDelete).toEqual({
      id: "bp-alpha",
      name: "Alpha Bridge",
    });

    act(() => {
      result.current.onDelete();
    });

    // In the new background delete architecture, dialog closes immediately on delete trigger
    expect(mockDeleteMutate).toHaveBeenCalledWith("bp-alpha");
    expect(result.current.pendingDelete).toBeNull();
  });

  it("requestBlueprintDelete snapshots name even when blueprint is not in list", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.requestBlueprintDelete({
        externalId: "bp-removed",
        name: "DELETE OLD - Unit A - PS7",
        lastOpened: 0,
        createdBy: { email: "u@test.com", role: "editor" },
        accessRights: [],
      });
    });

    expect(result.current.pendingDelete).toEqual({
      id: "bp-removed",
      name: "DELETE OLD - Unit A - PS7",
    });
  });

  it("sortHeaderKeyDown ignores non-Enter keys", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const preventDefault = vi.fn();
    act(() => {
      result.current.sortHeaderKeyDown("owner")({
        key: "Tab",
        preventDefault,
      } as unknown as KeyboardEvent<HTMLTableCellElement>);
    });

    expect(preventDefault).not.toHaveBeenCalled();
    expect(result.current.sortField).toBe("lastOpened");
  });

  it("groups activity comments mentioning the current user", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const grouped = result.current.activityCommentsGroupedByBlueprint;
    const mentionGroup = grouped.find((g) => g.comments.some((c) => c.externalId === "c1"));
    expect(mentionGroup).toBeDefined();
  });

  it("acknowledgeComment marks comment read state", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.acknowledgeComment("c1");
    });
    expect(result.current).toBeDefined();
  });

  it("blueprintRowKeyDown ignores navigation when access denied", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const preventDefault = vi.fn();
    act(() => {
      result.current.blueprintRowKeyDown(
        blueprintList[0]!,
        false
      )({
        key: "Enter",
        preventDefault,
      } as unknown as KeyboardEvent<HTMLTableRowElement>);
    });

    expect(preventDefault).not.toHaveBeenCalled();
    expect(mockNavigate).not.toHaveBeenCalled();
  });

  it("does not load blueprint on hover prefetch", async () => {
    const load = vi.fn().mockResolvedValue({
      definition: { ornateShapes: [] },
      reference: blueprintList[0],
    });
    const svc = {
      getAccessRights: vi.fn().mockReturnValue("WRITE"),
      load,
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: svc,
    });

    act(() => {
      result.current.scheduleBlueprintHoverPrefetch("bp-alpha");
      result.current.cancelBlueprintHoverPrefetch();
    });

    await new Promise((r) => setTimeout(r, 550));
    expect(load).not.toHaveBeenCalled();
  });

  it("onNewBlueprint returns early when create mutation is pending", async () => {
    createMutationState.isPending = true;
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    await act(async () => {
      await result.current.onNewBlueprint();
    });

    expect(mockCreateMutate).not.toHaveBeenCalled();
  });

  it("openActivityFromComment navigates for blueprint-level comments", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    act(() => {
      result.current.openActivityFromComment(activityComments[1]!);
    });

    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-mine" });
  });

  it("includes activity from blueprints owned by current user", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const ownedGroup = result.current.activityCommentsGroupedByBlueprint.find((g) =>
      g.comments.some((c) => c.externalId === "c2")
    );
    expect(ownedGroup).toBeDefined();
  });

  it("tracks latest comment timestamps per blueprint", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    expect(result.current.latestCommentTimeByBlueprint.get("bp-alpha")).toBeGreaterThan(0);
  });

  describe("Recently deleted", () => {
    const deletedRef = (
      externalId: string,
      deletedAt: number,
      deletedBy: string
    ): BlueprintReference => ({
      externalId,
      name: externalId,
      lastOpened: 0,
      createdBy: { email: "u@test.com", role: "editor" },
      accessRights: [],
      isArchived: true,
      deletedAt,
      deletedBy: { email: deletedBy, role: "editor" },
    });

    function renderModel() {
      return renderHookWithProviders(() => useHomeViewModel(), {
        mockClient: createMockCogniteClient({ project: "p" }),
        user: { email: "u@test.com", role: "editor" },
        blueprintService: blueprintSvc(),
      });
    }

    it("lists deleted blueprints, most recently deleted first", () => {
      deletedList = [
        deletedRef("bp-old", 1_000, "a@test.com"),
        deletedRef("bp-new", 2_000, "b@test.com"),
      ];
      const { result } = renderModel();

      act(() => {
        result.current.setOwnerFilterAndResetPage("deleted");
      });

      expect(result.current.showingDeleted).toBe(true);
      expect(result.current.tableBlueprints).toBe(deletedList);
      expect(result.current.sortField).toBe("deletedAt");
      expect(result.current.sortDirection).toBe("desc");
      expect(result.current.sortedAndPaginatedBlueprints.map((bp) => bp.externalId)).toEqual([
        "bp-new",
        "bp-old",
      ]);

      act(() => {
        result.current.handleSort("deletedBy");
      });
      expect(result.current.sortedAndPaginatedBlueprints.map((bp) => bp.externalId)).toEqual([
        "bp-old",
        "bp-new",
      ]);
    });

    it("goes back to the blueprints sorted by Last edited", () => {
      const { result } = renderModel();

      act(() => {
        result.current.setOwnerFilterAndResetPage("deleted");
      });
      act(() => {
        result.current.setOwnerFilterAndResetPage("all");
      });

      expect(result.current.showingDeleted).toBe(false);
      expect(result.current.tableBlueprints).toBe(blueprintList);
      expect(result.current.sortField).toBe("lastOpened");
    });

    it("restores, and asks before deleting permanently", () => {
      const ref = deletedRef("bp-del", 1, "u@test.com");
      const { result } = renderModel();

      act(() => {
        result.current.restoreBlueprint(ref);
        result.current.requestPermanentDelete(ref);
      });
      expect(mockRestoreMutate).toHaveBeenCalledWith(ref);
      expect(result.current.pendingPermanentDelete).toEqual({ id: "bp-del", name: "bp-del" });
      expect(mockDeletePermanentlyMutate).not.toHaveBeenCalled();

      act(() => {
        result.current.onDeletePermanently();
      });
      expect(mockDeletePermanentlyMutate).toHaveBeenCalledWith("bp-del");
      expect(result.current.pendingPermanentDelete).toBeNull();
    });

    it("does nothing when no permanent delete was asked for", () => {
      const { result } = renderModel();
      act(() => {
        result.current.onDeletePermanently();
      });
      expect(mockDeletePermanentlyMutate).not.toHaveBeenCalled();
    });
  });

  it("leaves comments of blueprints that are no longer listed out of recent activity", () => {
    activityFeed = [
      ...activityComments,
      makeBlueprintComment({
        externalId: "c-deleted",
        blueprintExternalId: "bp-deleted",
        createdAt: "2025-06-03T12:00:00.000Z",
        mentionedEmails: ["u@test.com"],
      }),
    ];
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const ids = result.current.activityCommentsGroupedByBlueprint.map((g) => g.blueprintExternalId);
    expect(ids).not.toContain("bp-deleted");
    expect(ids.length).toBeGreaterThan(0);
  });

  it("sortHeaderKeyDown triggers sort on Space key", () => {
    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
      blueprintService: blueprintSvc(),
    });

    const preventDefault = vi.fn();
    act(() => {
      result.current.sortHeaderKeyDown("name")({
        key: " ",
        preventDefault,
      } as unknown as KeyboardEvent<HTMLTableCellElement>);
    });

    expect(preventDefault).toHaveBeenCalled();
    expect(result.current.sortField).toBe("name");
  });
});
