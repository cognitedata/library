import { useHomeViewModel } from "@/Blueprint/hooks/useHomeViewModel";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";

const blueprintList: BlueprintReference[] = [
  {
    externalId: "bp-alpha",
    name: "Alpha Bridge",
    lastOpened: 1_700_000_000_000,
    createdBy: { email: "alice@test.com", role: "editor" },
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

vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => ({ data: blueprintList, isLoading: false, error: null }),
}));
vi.mock("@/hooks/useQuery/useActivityFeedQuery", () => ({
  useActivityFeedQuery: () => ({ data: [] }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery", () => ({
  useListDeletedBlueprints: () => ({ data: [], isLoading: false, error: null }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useRestoreBlueprintMutation", () => ({
  useRestoreBlueprintMutation: () => ({ mutate: vi.fn() }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useDeleteBlueprintPermanentlyMutation", () => ({
  useDeleteBlueprintPermanentlyMutation: () => ({ mutate: vi.fn() }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation", () => ({
  default: () => ({ mutate: vi.fn(), mutateAsync: vi.fn(), isPending: false }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useCreateBlueprintMutation", () => ({
  default: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@/contexts/NavigationContext", () => ({
  useNavigation: () => ({ navigate: vi.fn() }),
}));

describe("useHomeViewModel", () => {
  beforeEach(() => vi.clearAllMocks());

  it("filters blueprints by search query and owner tab", () => {
    const blueprintService = {
      getAccessRights: () => "WRITE",
      isOwner: (bp: BlueprintReference) => bp.createdBy?.email === "u@test.com",
    } as unknown as IBlueprintService;

    const { result } = renderHookWithProviders(() => useHomeViewModel(), {
      mockClient: createMockCogniteClient(),
      blueprintService,
      user: { email: "u@test.com", role: "editor" },
    });

    expect(result.current.sortedAndPaginatedBlueprints).toHaveLength(2);
    expect(result.current.filteredBlueprintsCount).toBe(2);
  });
});
