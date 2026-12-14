import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintComment, BlueprintReference } from "@/Blueprint/typings";
import { DELETE_PERMANENTLY_NOT_ALLOWED } from "@/Blueprint/utils/blueprint-actions";
import { Home } from "@/pages/Home";
import { makeBlueprintComment, makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useEffect } from "react";
import { useSetRecoilState } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockNavigate = vi.fn();
const mockDeleteMutateAsync = vi.fn();
const mockCreateMutateAsync = vi.fn();
const mockRenameBlueprint = vi.fn();
const mockDuplicateMutate = vi.fn();
const deleteMutationState = vi.hoisted(() => ({ isPending: false }));

let listQueryState: {
  data: BlueprintReference[] | undefined;
  isLoading: boolean;
  error: unknown;
} = { data: [], isLoading: false, error: null };

let activityFeedData: BlueprintComment[] = [];
let canEdit = true;
let accessRightsForId = new Map<string, "WRITE" | "READ" | "NONE">();
let deletedListData: BlueprintReference[] = [];
let ownedIds = new Set<string>();
const mockRestoreMutate = vi.fn();
const mockDeletePermanentlyMutate = vi.fn();

const SetPendingOps = ({ duplicating }: { duplicating: string[] }) => {
  const setOps = useSetRecoilState(pendingBlueprintOpsAtom);
  useEffect(() => {
    setOps({ deleting: [], duplicating });
  }, [duplicating, setOps]);
  return null;
};

const blueprintList: BlueprintReference[] = [
  makeBlueprintReference({
    externalId: "bp-alpha",
    name: "Alpha Bridge",
    lastOpened: 1_700_000_000_000,
    createdBy: { email: "alice@test.com", role: "editor" },
    accessType: "PUBLIC",
  }),
  makeBlueprintReference({
    externalId: "bp-beta",
    name: "Beta Plant",
    lastOpened: 1_800_000_000_000,
    createdBy: { email: "bob@test.com", role: "editor" },
    visibility: "PRIVATE",
  }),
  makeBlueprintReference({
    externalId: "bp-mine",
    name: "My Drawing",
    lastOpened: 1_900_000_000_000,
    createdBy: { email: "u@test.com", role: "editor" },
  }),
];

function manyBlueprints(count: number): BlueprintReference[] {
  return Array.from({ length: count }, (_, i) =>
    makeBlueprintReference({
      externalId: `bp-page-${i}`,
      name: `Blueprint ${String(i).padStart(2, "0")}`,
      lastOpened: 1_600_000_000_000 + i * 1_000,
      createdBy: { email: "u@test.com", role: "editor" },
    })
  );
}

// Consumed via a direct hook import; stubbed to control the blueprint list without CDF network queries.
vi.mock("@/Blueprint/hooks/useQuery/useListBlueprintsQuery", () => ({
  default: () => listQueryState,
}));

// Consumed via a direct hook import; stubbed to supply mock activity feed comments without network calls.
vi.mock("@/hooks/useQuery/useActivityFeedQuery", () => ({
  useActivityFeedQuery: () => ({ data: activityFeedData }),
}));

// Consumed via a direct hook import; stubbed to control Recently deleted rows without CDF queries.
vi.mock("@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery", () => ({
  useListDeletedBlueprints: (enabled: boolean) => ({
    data: enabled ? deletedListData : undefined,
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
  default: () => ({
    mutate: mockDeleteMutateAsync,
    mutateAsync: mockDeleteMutateAsync,
    get isPending() {
      return deleteMutationState.isPending;
    },
  }),
}));

// Consumed via a direct hook import; stubbed to spy on duplicate mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation", () => ({
  useDuplicateBlueprintMutation: () => ({
    mutate: mockDuplicateMutate,
    isPending: false,
  }),
}));

// Consumed via a direct hook import; stubbed to spy on create mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useCreateBlueprintMutation", () => ({
  default: () => ({ mutateAsync: mockCreateMutateAsync, isPending: false }),
}));

// Collaborator modal component; a simple stub isolates home page rendering from share modal internals.
vi.mock("@/Blueprint/components/BlueprintShareModal/BlueprintShareModal", () => ({
  BlueprintShareModal: ({ blueprint }: { blueprint: BlueprintReference }) => (
    <div>Share modal for {blueprint.externalId}</div>
  ),
}));

// Consumed via a direct hook import; stubbed to control the user role and edit permissions.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: () => ({ role: canEdit ? "editor" : "viewer", canEdit }),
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
    getAccessRights: vi.fn((bp: BlueprintReference) => {
      return accessRightsForId.get(bp.externalId) ?? "WRITE";
    }),
    isOwner: vi.fn((bp: BlueprintReference) => ownedIds.has(bp.externalId)),
    renameBlueprint: mockRenameBlueprint,
  } as unknown as IBlueprintService;
}

function renderHome() {
  return renderWithProviders(<Home />, {
    mockClient: createMockCogniteClient({ project: "p" }),
    user: { email: "u@test.com", role: "editor" },
    blueprintService: blueprintSvc(),
  });
}

describe("Home", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    localStorage.clear();
    deleteMutationState.isPending = false;
    listQueryState = { data: [], isLoading: false, error: null };
    activityFeedData = [];
    canEdit = true;
    accessRightsForId = new Map();
    deletedListData = [];
    ownedIds = new Set();
  });

  it("renders blueprint hub heading and empty state", async () => {
    renderHome();
    expect(await screen.findByRole("heading", { name: /Blueprints/i })).toBeInTheDocument();
    expect(screen.getByText(/no blueprints yet/i)).toBeInTheDocument();
    expect(screen.getByText(/No recent comments in the last 90 days/i)).toBeInTheDocument();
  });

  it("shows loading state while blueprints fetch", () => {
    listQueryState = { data: undefined, isLoading: true, error: null };
    renderHome();
    expect(screen.getByText(/One moment while we fetch your blueprints/i)).toBeInTheDocument();
  });

  it("shows error state when blueprint list fails", () => {
    listQueryState = {
      data: undefined,
      isLoading: false,
      error: new Error("Network down"),
    };
    renderHome();
    expect(screen.getByText(/Error loading blueprints: Network down/i)).toBeInTheDocument();
  });

  it("shows unknown error message for non-Error failures", () => {
    listQueryState = { data: undefined, isLoading: false, error: "boom" };
    renderHome();
    expect(screen.getByText(/Error loading blueprints: Unknown error/i)).toBeInTheDocument();
  });

  it("renders blueprint table with access badges and row actions", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    expect(await screen.findByText("Alpha Bridge")).toBeInTheDocument();
    expect(screen.getByText("Beta Plant")).toBeInTheDocument();
    expect(screen.getByText("Public")).toBeInTheDocument();
    expect(screen.getAllByText("Private").length).toBeGreaterThanOrEqual(1);

    await user.click(screen.getByRole("columnheader", { name: /Name/i }));
    expect(screen.getByRole("columnheader", { name: /Name/i })).toHaveClass("sorted-asc");
  });

  it("titles the time column Last edited and lists the most recently edited first", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    renderHome();

    expect(await screen.findByText("Alpha Bridge")).toBeInTheDocument();
    const header = screen.getByRole("columnheader", { name: "Last edited" });
    expect(header).toHaveClass("sorted-desc");
    expect(screen.queryByRole("columnheader", { name: /Last opened/i })).not.toBeInTheDocument();

    const names = screen
      .getAllByRole("row")
      .map((row) => row.textContent ?? "")
      .filter((text) => /Alpha Bridge|Beta Plant|My Drawing/.test(text))
      .map((text) => ["My Drawing", "Beta Plant", "Alpha Bridge"].find((n) => text.includes(n)));
    expect(names).toEqual(["My Drawing", "Beta Plant", "Alpha Bridge"]);
  });

  it("shows only the menu, with Share, Rename, Duplicate and Delete, and no Download", async () => {
    listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Alpha Bridge");
    const row = screen.getByText("Alpha Bridge").closest("tr")!;
    const buttons = within(row).getAllByRole("button");
    expect(buttons.map((b) => b.getAttribute("aria-label"))).toEqual(["More actions"]);
    expect(within(row).queryByRole("button", { name: "Share" })).toBeNull();
    expect(within(row).queryByRole("button", { name: "Download" })).toBeNull();
    // The same horizontal three-dots icon as every other overflow menu.
    expect(row.querySelectorAll("svg.tabler-icon-dots")).toHaveLength(1);
    expect(row.querySelector("svg.tabler-icon-dots-vertical")).toBeNull();

    await user.click(within(row).getByRole("button", { name: "More actions" }));
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((i) => i.textContent)).toEqual(["Share", "Rename", "Duplicate", "Delete"]);
  });

  it("opens the share modal from the Share menu item", async () => {
    listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Alpha Bridge");
    await user.click(screen.getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Share" }));
    expect(await screen.findByText("Share modal for bp-alpha")).toBeInTheDocument();
  });

  it("read access still allows Duplicate, but not Share, Rename or Delete", async () => {
    listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
    accessRightsForId.set("bp-alpha", "READ");
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Alpha Bridge");
    await user.click(screen.getByRole("button", { name: "More actions" }));
    expect(await screen.findByRole("menuitem", { name: "Duplicate" })).toBeInTheDocument();
    expect(screen.queryByRole("menuitem", { name: "Share" })).toBeNull();
    expect(screen.queryByRole("menuitem", { name: "Rename" })).toBeNull();
    expect(screen.queryByRole("menuitem", { name: "Delete" })).toBeNull();
  });

  it("shows no action buttons at all for a viewer", async () => {
    canEdit = false;
    listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
    renderHome();

    await screen.findByText("Alpha Bridge");
    expect(screen.queryByRole("button", { name: "Share" })).toBeNull();
    expect(screen.queryByRole("button", { name: "More actions" })).toBeNull();
  });

  describe("inline rename", () => {
    async function startRename() {
      listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
      const user = userEvent.setup();
      renderHome();
      await screen.findByText("Alpha Bridge");
      await user.click(screen.getByRole("button", { name: "More actions" }));
      await user.click(await screen.findByRole("menuitem", { name: "Rename" }));
      const input = (await screen.findByRole("textbox", {
        name: "Blueprint name",
      })) as HTMLInputElement;
      return { user, input };
    }

    it("focuses the input with the whole name selected", async () => {
      const { input } = await startRename();
      await waitFor(() => expect(input).toHaveFocus());
      expect(input.value).toBe("Alpha Bridge");
      expect(input.selectionStart).toBe(0);
      expect(input.selectionEnd).toBe("Alpha Bridge".length);
    });

    it("saves on Enter without opening the blueprint", async () => {
      const { user, input } = await startRename();
      await user.clear(input);
      await user.type(input, "Gamma Bridge{Enter}");
      await waitFor(() =>
        expect(mockRenameBlueprint).toHaveBeenCalledWith("bp-alpha", "Gamma Bridge")
      );
      expect(mockNavigate).not.toHaveBeenCalled();
      expect(screen.queryByRole("textbox", { name: "Blueprint name" })).toBeNull();
    });

    it("saves on blur", async () => {
      const { user, input } = await startRename();
      await user.clear(input);
      await user.type(input, "Gamma Bridge");
      await user.tab();
      await waitFor(() =>
        expect(mockRenameBlueprint).toHaveBeenCalledWith("bp-alpha", "Gamma Bridge")
      );
    });

    it("cancels on Escape", async () => {
      const { user, input } = await startRename();
      await user.type(input, "{Escape}");
      expect(mockRenameBlueprint).not.toHaveBeenCalled();
      expect(screen.queryByRole("textbox", { name: "Blueprint name" })).toBeNull();
      expect(screen.getByText("Alpha Bridge")).toBeInTheDocument();
    });

    it("cancels an empty or unchanged name", async () => {
      const { user, input } = await startRename();
      await user.clear(input);
      await user.type(input, "   {Enter}");
      expect(mockRenameBlueprint).not.toHaveBeenCalled();
      expect(screen.queryByRole("textbox", { name: "Blueprint name" })).toBeNull();

      await user.click(screen.getByRole("button", { name: "More actions" }));
      await user.click(await screen.findByRole("menuitem", { name: "Rename" }));
      await user.type(await screen.findByRole("textbox", { name: "Blueprint name" }), "{Enter}");
      expect(mockRenameBlueprint).not.toHaveBeenCalled();
    });
  });

  it("filters blueprints via search and clears search", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Alpha Bridge");
    const search = screen.getByLabelText("Search blueprints");
    await user.type(search, "alpha");
    expect(screen.getByText("Alpha Bridge")).toBeInTheDocument();
    expect(screen.queryByText("Beta Plant")).not.toBeInTheDocument();

    await user.click(screen.getByLabelText("Clear search"));
    expect(search).toHaveValue("");
    expect(screen.getByText("Beta Plant")).toBeInTheDocument();
  });

  it("filters to my blueprints via owner select", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("My Drawing");
    await user.click(screen.getByRole("button", { name: "All owners" }));
    await user.click(screen.getByRole("option", { name: "My blueprints" }));

    expect(screen.getByText("My Drawing")).toBeInTheDocument();
    expect(screen.queryByText("Alpha Bridge")).not.toBeInTheDocument();
  });

  it("hides New Blueprint when user cannot edit", async () => {
    canEdit = false;
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    renderHome();

    await screen.findByText("Alpha Bridge");
    expect(screen.queryByRole("button", { name: /New Blueprint/i })).not.toBeInTheDocument();
  });

  it("shows no-access styling and blocks navigation for restricted blueprints", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    accessRightsForId.set("bp-alpha", "NONE");
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Alpha Bridge");
    expect(screen.getByText(/No Access/i)).toBeInTheDocument();

    await user.click(screen.getByText("Alpha Bridge"));
    expect(mockNavigate).not.toHaveBeenCalled();
  });

  it("navigates when an accessible blueprint row is clicked", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    await user.click(await screen.findByText("My Drawing"));
    expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-mine" });
  });

  it("opens delete modal and confirms deletion", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    const row = (await screen.findByText("My Drawing")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "More actions" }));
    await user.click(screen.getByRole("menuitem", { name: "Delete" }));

    expect(screen.getByRole("heading", { name: "Delete blueprint" })).toBeInTheDocument();
    const deleteButtons = screen.getAllByRole("button", { name: "Delete" });
    await user.click(deleteButtons[deleteButtons.length - 1]!);
    expect(mockDeleteMutateAsync).toHaveBeenCalledWith("bp-mine");
  });

  it("keeps snapped blueprint name in delete modal when list no longer contains it", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    const view = renderHome();

    const row = (await screen.findByText("My Drawing")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "More actions" }));
    await user.click(screen.getByRole("menuitem", { name: "Delete" }));

    expect(screen.getByRole("heading", { name: "Delete blueprint" })).toBeInTheDocument();
    expect(screen.getByText(/Are you sure you want to delete/)).toHaveTextContent("My Drawing");

    listQueryState = {
      data: blueprintList.filter((b) => b.externalId !== "bp-mine"),
      isLoading: false,
      error: null,
    };
    view.rerender(<Home />);

    expect(screen.getByText(/Are you sure you want to delete/)).toHaveTextContent("My Drawing");
    expect(screen.queryByText("Untitled Blueprint")).not.toBeInTheDocument();
  });

  it("closes delete dialog immediately upon confirming deletion without awaiting background delete", async () => {
    // Under the new background delete architecture, confirming deletion immediately
    // closes the modal without awaiting the mutation, allowing the user to continue working.
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    mockDeleteMutateAsync.mockImplementation(() => new Promise(() => {}));
    const user = userEvent.setup();
    renderHome();

    const row = (await screen.findByText("My Drawing")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "More actions" }));
    await user.click(screen.getByRole("menuitem", { name: "Delete" }));

    expect(screen.getByRole("heading", { name: "Delete blueprint" })).toBeInTheDocument();
    const deleteButtons = screen.getAllByRole("button", { name: "Delete" });
    await user.click(deleteButtons[deleteButtons.length - 1]!);

    await waitFor(() => expect(mockDeleteMutateAsync).toHaveBeenCalledWith("bp-mine"));
    expect(screen.queryByRole("heading", { name: "Delete blueprint" })).not.toBeInTheDocument();
  });

  it("closes duplicate dialog immediately upon confirming duplicate without awaiting mutation", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    const row = (await screen.findByText("My Drawing")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "More actions" }));
    await user.click(screen.getByRole("menuitem", { name: "Duplicate" }));

    expect(screen.getByRole("heading", { name: "Duplicate blueprint" })).toBeInTheDocument();
    const duplicateButton = screen.getByRole("button", { name: "Duplicate" });
    await user.click(duplicateButton);

    expect(mockDuplicateMutate).toHaveBeenCalledWith(
      expect.objectContaining({
        sourceExternalId: "bp-mine",
        copyExternalId: expect.any(String),
        name: "Copy of My Drawing",
      })
    );
    expect(screen.queryByRole("heading", { name: "Duplicate blueprint" })).not.toBeInTheDocument();
  });

  it("a delete still running in the background does not lock the next delete dialog", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    deleteMutationState.isPending = true;
    const user = userEvent.setup();
    renderHome();

    const row = (await screen.findByText("Alpha Bridge")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "More actions" }));
    await user.click(screen.getByRole("menuitem", { name: "Delete" }));

    expect(screen.getByRole("button", { name: "Cancel" })).toBeEnabled();
    const deleteButtons = screen.getAllByRole("button", { name: "Delete" });
    await user.click(deleteButtons[deleteButtons.length - 1]!);
    expect(mockDeleteMutateAsync).toHaveBeenCalledWith("bp-alpha");
  });

  it("renders pending duplicating row disabled with Duplicating… label and disabled actions", async () => {
    listQueryState = { data: [blueprintList[0]], isLoading: false, error: null };
    const user = userEvent.setup();
    renderWithProviders(
      <>
        <SetPendingOps duplicating={["bp-alpha"]} />
        <Home />
      </>,
      {
        mockClient: createMockCogniteClient({ project: "p" }),
        user: { email: "u@test.com", role: "editor" },
        blueprintService: blueprintSvc(),
      }
    );

    await screen.findByText("Alpha Bridge");
    expect(screen.getByText("Duplicating…")).toBeInTheDocument();

    const row = screen.getByText("Alpha Bridge").closest("tr")!;
    await user.click(row);
    expect(mockNavigate).not.toHaveBeenCalled();

    const disabledContainer = row.querySelector('[data-disabled-reason="Duplicating…"]');
    expect(disabledContainer).toBeInTheDocument();
    const actionsButton = within(row).getByRole("button", { name: "More actions" });
    expect(actionsButton).toBeDisabled();
  });

  it("renders table with table-fixed layout and colgroup widths", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    renderHome();

    await screen.findByText("Alpha Bridge");
    const table = screen.getByRole("table");
    expect(table).toHaveClass("table-fixed");

    const cols = table.querySelectorAll("colgroup col");
    expect(cols).toHaveLength(5);
    expect(cols[1]).toHaveClass("w-[22%]");
    expect(cols[2]).toHaveClass("w-[18%]");
    expect(cols[3]).toHaveClass("w-[12%]");
    expect(cols[4]).toHaveClass("w-[120px]");
  });

  it("truncates long blueprint name with title attribute", async () => {
    const longName =
      "A very long blueprint name that exceeds the usual column width and should be truncated";
    const longEmail =
      "a-very-long-user-email-address-for-testing-truncation@example.cognitedata.com";
    listQueryState = {
      data: [
        makeBlueprintReference({
          externalId: "bp-long",
          name: longName,
          lastOpened: 1_700_000_000_000,
          createdBy: { email: longEmail, role: "editor" },
        }),
      ],
      isLoading: false,
      error: null,
    };
    renderHome();

    const nameSpan = await screen.findByTitle(longName);
    expect(nameSpan).toHaveClass("truncate");
    expect(nameSpan.textContent).toBe(longName);

    const emailCell = screen.getByTitle(longEmail);
    expect(emailCell).toHaveClass("truncate");
    expect(emailCell.textContent).toBe(longEmail);
  });

  it("paginates when more than one page of blueprints", async () => {
    listQueryState = { data: manyBlueprints(25), isLoading: false, error: null };
    const user = userEvent.setup();
    renderHome();

    expect(await screen.findByText(/Page 1 of 2/i)).toBeInTheDocument();
    expect(screen.getByText("Blueprint 24")).toBeInTheDocument();
    expect(screen.queryByText("Blueprint 00")).not.toBeInTheDocument();

    await user.click(screen.getByLabelText("Next page"));
    expect(await screen.findByText(/Page 2 of 2/i)).toBeInTheDocument();
    expect(screen.getByText("Blueprint 00")).toBeInTheDocument();
  });

  it("renders activity comments, collapses groups, and acknowledges comments", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    activityFeedData = [
      makeBlueprintComment({
        externalId: "c-1",
        blueprintExternalId: "bp-mine",
        text: "Check valve pressure",
        authorEmail: "alice@test.com",
        createdAt: new Date(Date.now() + 60_000).toISOString(),
      }),
      makeBlueprintComment({
        externalId: "c-2",
        blueprintExternalId: "bp-mine",
        text: "Second note",
        authorEmail: "bob@test.com",
        createdAt: new Date(Date.now() + 120_000).toISOString(),
      }),
    ];
    const user = userEvent.setup();
    renderHome();

    await screen.findByText("Check valve pressure");
    expect(screen.getByText("2 comments")).toBeInTheDocument();

    await user.click(screen.getByLabelText("Collapse comment group"));
    expect(screen.queryByText("Check valve pressure")).not.toBeInTheDocument();

    await user.click(screen.getByLabelText("Expand comment group"));
    await user.click(screen.getAllByLabelText("Mark as acknowledged")[0]!);
    expect(screen.getByLabelText("Acknowledged")).toBeInTheDocument();
  });

  it("opens blueprint from activity comment click", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    activityFeedData = [
      makeBlueprintComment({
        externalId: "c-open",
        blueprintExternalId: "bp-mine",
        text: "Open from feed",
        authorEmail: "alice@test.com",
        createdAt: new Date().toISOString(),
        mentionedEmails: ["u@test.com"],
      }),
    ];
    const user = userEvent.setup();
    renderHome();

    await user.click(await screen.findByText("Open from feed"));
    await waitFor(() => {
      expect(mockNavigate).toHaveBeenCalledWith("blueprint", { blueprintId: "bp-mine" });
    });
  });

  describe("Recently deleted", () => {
    const deletedAt = new Date(2026, 10, 3, 14, 5).getTime();
    const deletedRow = makeBlueprintReference({
      externalId: "bp-gone",
      name: "Gone Plant",
      createdBy: { email: "alice@test.com", role: "editor" },
      isArchived: true,
      deletedAt,
      deletedBy: { email: "bob@test.com", role: "editor" },
    });

    async function showRecentlyDeleted() {
      listQueryState = { data: blueprintList, isLoading: false, error: null };
      deletedListData = [deletedRow];
      const user = userEvent.setup();
      renderHome();
      await screen.findByText("Alpha Bridge");
      await user.click(screen.getByRole("button", { name: "All owners" }));
      await user.click(screen.getByRole("option", { name: "Recently deleted" }));
      const row = (await screen.findByText("Gone Plant")).closest("tr")!;
      return { user, row };
    }

    async function openRowMenu(user: ReturnType<typeof userEvent.setup>, row: HTMLElement) {
      await user.click(within(row).getByRole("button", { name: "More actions" }));
      return screen.findAllByRole("menuitem");
    }

    it("lists deleted blueprints with when and by whom, and does not open them", async () => {
      const { user, row } = await showRecentlyDeleted();

      expect(screen.queryByText("Alpha Bridge")).not.toBeInTheDocument();
      expect(screen.getByRole("columnheader", { name: "Deleted" })).toHaveClass("sorted-desc");
      expect(screen.getByRole("columnheader", { name: "Deleted by" })).toBeInTheDocument();
      expect(screen.queryByRole("columnheader", { name: "Last edited" })).toBeNull();
      expect(within(row).getByText("Nov 3, 2026 2:05 PM")).toBeInTheDocument();
      expect(within(row).getByText("bob@test.com")).toBeInTheDocument();

      await user.click(within(row).getByText("Gone Plant"));
      expect(mockNavigate).not.toHaveBeenCalled();
    });

    it("offers Restore and Delete permanently, and nothing else", async () => {
      ownedIds.add("bp-gone");
      const { user, row } = await showRecentlyDeleted();

      const items = await openRowMenu(user, row);
      expect(items.map((item) => item.textContent)).toEqual(["Restore", "Delete permanently"]);
      await user.click(screen.getByRole("menuitem", { name: "Restore" }));
      expect(mockRestoreMutate).toHaveBeenCalledWith(deletedRow);
    });

    it("asks before deleting permanently and says it is irreversible", async () => {
      ownedIds.add("bp-gone");
      const { user, row } = await showRecentlyDeleted();

      await openRowMenu(user, row);
      await user.click(screen.getByRole("menuitem", { name: "Delete permanently" }));
      expect(screen.getByText("Delete blueprint permanently")).toBeInTheDocument();
      expect(screen.getByText(/This is/)).toHaveTextContent("irreversible");
      await user.click(screen.getByRole("button", { name: "Delete permanently" }));
      expect(mockDeletePermanentlyMutate).toHaveBeenCalledWith("bp-gone");
    });

    it("disables Delete permanently, with the reason, for anyone but the owner", async () => {
      accessRightsForId.set("bp-gone", "READ");
      const { user, row } = await showRecentlyDeleted();

      const items = await openRowMenu(user, row);
      expect(items.map((item) => item.textContent)).toEqual(["Delete permanently"]);
      expect(items[0]).toHaveAttribute("aria-disabled", "true");
      expect(
        document.querySelector(`[data-disabled-reason="${DELETE_PERMANENTLY_NOT_ALLOWED}"]`)
      ).toBeInTheDocument();
      await user.click(items[0]!);
      expect(screen.queryByText("Delete blueprint permanently")).not.toBeInTheDocument();
    });

    it("says when Recently deleted is empty", async () => {
      listQueryState = { data: blueprintList, isLoading: false, error: null };
      const user = userEvent.setup();
      renderHome();
      await screen.findByText("Alpha Bridge");
      await user.click(screen.getByRole("button", { name: "All owners" }));
      await user.click(screen.getByRole("option", { name: "Recently deleted" }));

      expect(await screen.findByText(/Nothing in Recently deleted/)).toBeInTheDocument();
    });
  });

  it("creates a new blueprint when New Blueprint is clicked", async () => {
    listQueryState = { data: blueprintList, isLoading: false, error: null };
    mockCreateMutateAsync.mockResolvedValue({ externalId: "bp-new" });
    const user = userEvent.setup();
    renderHome();

    await user.click(await screen.findByRole("button", { name: /New Blueprint/i }));
    await waitFor(() => {
      expect(mockCreateMutateAsync).toHaveBeenCalled();
    });
  });
});
