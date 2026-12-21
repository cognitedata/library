import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { BlueprintReference } from "@/Blueprint/typings";
import { Home } from "@/pages/Home";
import { makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockNavigate = vi.fn();
const mockCreateMutateAsync = vi.fn();

let listQueryState: {
  data: BlueprintReference[] | undefined;
  isLoading: boolean;
  error: unknown;
} = { data: [], isLoading: false, error: null };

vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => listQueryState,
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
vi.mock("@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation", () => ({
  useDuplicateBlueprintMutation: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useCreateBlueprintMutation", () => ({
  default: () => ({ mutateAsync: mockCreateMutateAsync, isPending: false }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useRenameBlueprintMutation", () => ({
  useRenameBlueprintMutation: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({
      navigate: mockNavigate,
      currentPage: "home" as const,
      activeBlueprintId: null,
    }),
  };
});

describe("Home", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    listQueryState = {
      data: [
        makeBlueprintReference({
          externalId: "bp-alpha",
          name: "Alpha Bridge",
          lastOpened: 1_700_000_000_000,
        }),
        makeBlueprintReference({
          externalId: "bp-beta",
          name: "Beta Plant",
          lastOpened: 1_800_000_000_000,
        }),
      ],
      isLoading: false,
      error: null,
    };
  });

  it("renders blueprints and filters by search", async () => {
    const user = userEvent.setup();
    renderWithProviders(<Home />, {
      blueprintService: { getAccessRights: vi.fn(() => "WRITE") } as unknown as IBlueprintService,
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });

    expect(await screen.findByText("Alpha Bridge")).toBeInTheDocument();
    expect(screen.getByText("Beta Plant")).toBeInTheDocument();

    await user.type(screen.getByPlaceholderText(/search/i), "Alpha");
    expect(screen.getByText("Alpha Bridge")).toBeInTheDocument();
    expect(screen.queryByText("Beta Plant")).not.toBeInTheDocument();
  });
});
