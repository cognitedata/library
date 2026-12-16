import { getBlueprintArchivedStateQueryKey } from "@/Blueprint/hooks/useQuery/useBlueprintArchivedStateQuery";
import useFetchBlueprintDefinition from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { makeBlueprintDefinition, makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RecentlyDeletedBlueprintGate } from "./RecentlyDeletedBlueprintGate";

const mockNavigate = vi.fn();

// The notice links back to Home; stubbed to spy on navigation without the URL-backed provider.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({ navigate: mockNavigate, currentPage: "blueprint" as const }),
  };
});

const deletedBlueprint = makeBlueprintReference({
  externalId: "bp-del",
  name: "Gone Plant",
  isArchived: true,
  deletedAt: new Date(2026, 10, 3).getTime(),
  deletedBy: { email: "bob@test.com", role: "editor" },
});

const loadedBlueprint = {
  definition: makeBlueprintDefinition({ externalId: "bp-del" }),
  reference: makeBlueprintReference({ externalId: "bp-del" }),
};

/** Loads the blueprint the way BlueprintPage does; renders nothing of the canvas itself. */
function PageStub() {
  const { data, error } = useFetchBlueprintDefinition("bp-del");
  return <div data-testid="page">{data ? "loaded" : error ? "failed" : "loading"}</div>;
}

function renderGate(service: Partial<IBlueprintService>, queryClient?: QueryClient) {
  const blueprintService = {
    getAccessRights: vi.fn().mockReturnValue("WRITE"),
    isOwner: vi.fn().mockReturnValue(true),
    ...service,
  } as unknown as IBlueprintService;
  renderWithProviders(
    <RecentlyDeletedBlueprintGate blueprintId="bp-del">
      <PageStub />
    </RecentlyDeletedBlueprintGate>,
    {
      mockClient: createMockCogniteClient(),
      queryClient,
      user: { email: "u@test.com", role: "editor" },
      blueprintService,
    }
  );
  return blueprintService;
}

describe("RecentlyDeletedBlueprintGate", () => {
  beforeEach(() => {
    mockNavigate.mockReset();
  });

  it("shows that the blueprint is in Recently deleted instead of the page, without loading it", async () => {
    const service = renderGate({
      getArchivedState: vi.fn().mockResolvedValue({ archived: true, blueprint: deletedBlueprint }),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    expect(await screen.findByText("This blueprint is in Recently deleted")).toBeInTheDocument();
    expect(screen.queryByTestId("page")).not.toBeInTheDocument();
    expect(screen.getByText(/was deleted/)).toHaveTextContent(
      "Gone Plant was deleted by bob@test.com on Nov 3, 2026. Restore it to open it again."
    );
    expect(service.getArchivedState).toHaveBeenCalledTimes(1);
    expect(service.load).not.toHaveBeenCalled();
  });

  it("restores the blueprint and then opens it", async () => {
    const getArchivedState = vi
      .fn()
      .mockResolvedValueOnce({ archived: true, blueprint: deletedBlueprint })
      .mockResolvedValue({ archived: false });
    const load = vi.fn().mockResolvedValue(loadedBlueprint);
    const restore = vi.fn().mockResolvedValue(undefined);
    renderGate({ getArchivedState, load, restore });

    await userEvent.click(await screen.findByRole("button", { name: "Restore" }));

    expect(restore).toHaveBeenCalledWith("bp-del");
    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
    expect(screen.queryByText("This blueprint is in Recently deleted")).not.toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });

  it("holds the page back and shows the loading overlay while the deleted check is running", () => {
    renderGate({
      getArchivedState: () => new Promise(() => {}),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });
    expect(screen.queryByTestId("page")).not.toBeInTheDocument();
    expect(screen.getByText("Loading blueprint…")).toBeInTheDocument();
  });

  it("shows the loading overlay, not the page, while the blueprint service isn't ready", () => {
    renderWithProviders(
      <RecentlyDeletedBlueprintGate blueprintId="bp-del">
        <PageStub />
      </RecentlyDeletedBlueprintGate>,
      {
        mockClient: createMockCogniteClient(),
        user: { email: "u@test.com", role: "editor" },
      }
    );
    expect(screen.getByText("Loading blueprint…")).toBeInTheDocument();
    expect(screen.queryByTestId("page")).not.toBeInTheDocument();
  });

  it("renders children untouched when there is no blueprint id", () => {
    renderWithProviders(
      <RecentlyDeletedBlueprintGate blueprintId={null}>
        <div data-testid="child" />
      </RecentlyDeletedBlueprintGate>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByTestId("child")).toBeInTheDocument();
  });

  it("doesn't trust a cached answer from an earlier open", async () => {
    const queryClient = new QueryClient();
    queryClient.setQueryData(getBlueprintArchivedStateQueryKey("bp-del"), { archived: false });
    let answer!: (state: { archived: true; blueprint: typeof deletedBlueprint }) => void;
    const service = renderGate(
      {
        getArchivedState: () =>
          new Promise((resolve) => {
            answer = resolve;
          }),
        load: vi.fn().mockResolvedValue(loadedBlueprint),
      },
      queryClient
    );
    expect(screen.queryByTestId("page")).not.toBeInTheDocument();
    answer({ archived: true, blueprint: deletedBlueprint });
    expect(await screen.findByText("This blueprint is in Recently deleted")).toBeInTheDocument();
    expect(service.load).not.toHaveBeenCalled();
  });

  it("offers only the way back when the user can't restore it", async () => {
    renderGate({
      getArchivedState: vi.fn().mockResolvedValue({ archived: true, blueprint: deletedBlueprint }),
      getAccessRights: vi.fn().mockReturnValue("READ"),
    });

    expect(await screen.findByText(/Ask the owner to restore it/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Restore" })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Back to blueprints" }));
    expect(mockNavigate).toHaveBeenCalledWith("home");
  });

  it("leaves a blueprint that is not deleted to the page", async () => {
    const service = renderGate({
      getArchivedState: vi.fn().mockResolvedValue({ archived: false }),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
    expect(screen.queryByText("This blueprint is in Recently deleted")).not.toBeInTheDocument();
    expect(service.load).toHaveBeenCalledTimes(1);
  });

  it("opens the page when the deleted check fails", async () => {
    renderGate({
      getArchivedState: vi.fn().mockRejectedValue(new Error("network down")),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
  });
});
