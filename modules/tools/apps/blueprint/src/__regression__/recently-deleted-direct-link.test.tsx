/**
 * A link straight to a blueprint in Recently deleted used to reload it over and over: the page kept
 * being replaced by its loading screen and the full load ran several times a second. The route now
 * asks one small question first, and a deleted blueprint never mounts the page or loads its canvas.
 */
import useFetchBlueprintDefinition from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { BlueprintRoute } from "@/pages/BlueprintRoute";
import { makeBlueprintDefinition, makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const pageMounts = vi.fn();

// The app is opened on a direct link to a deleted blueprint.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({
      navigate: vi.fn(),
      currentPage: "blueprint" as const,
      activeBlueprintId: "bp-del",
    }),
  };
});

// The real page is huge; this stand-in loads the definition the way it does and counts its mounts.
vi.mock("@/Blueprint/pages/BlueprintPage", async () => {
  const React = await import("react");
  return {
    default: function PageStub() {
      React.useEffect(() => {
        pageMounts();
      }, []);
      const { data } = useFetchBlueprintDefinition("bp-del");
      return <div data-testid="page">{data ? "loaded" : "loading"}</div>;
    },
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

function renderRoute(service: Partial<IBlueprintService>) {
  const blueprintService = {
    getAccessRights: vi.fn().mockReturnValue("WRITE"),
    isOwner: vi.fn().mockReturnValue(true),
    ...service,
  } as unknown as IBlueprintService;
  renderWithProviders(<BlueprintRoute />, {
    mockClient: createMockCogniteClient(),
    user: { email: "u@test.com", role: "editor" },
    blueprintService,
  });
  return blueprintService;
}

describe("direct link to a blueprint in Recently deleted", () => {
  beforeEach(() => {
    pageMounts.mockReset();
    vi.useFakeTimers({ shouldAdvanceTime: true });
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("shows the notice and never loads the blueprint, however long it stays open", async () => {
    const service = renderRoute({
      getArchivedState: vi.fn().mockResolvedValue({ archived: true, blueprint: deletedBlueprint }),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    expect(await screen.findByText("This blueprint is in Recently deleted")).toBeInTheDocument();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });

    expect(screen.getByText("This blueprint is in Recently deleted")).toBeInTheDocument();
    expect(service.getArchivedState).toHaveBeenCalledTimes(1);
    expect(service.load).not.toHaveBeenCalled();
    expect(pageMounts).not.toHaveBeenCalled();
  });

  it("opens a blueprint that is not deleted once, with a single load", async () => {
    const service = renderRoute({
      getArchivedState: vi.fn().mockResolvedValue({ archived: false }),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });

    expect(pageMounts).toHaveBeenCalledTimes(1);
    expect(service.getArchivedState).toHaveBeenCalledTimes(1);
    expect(service.load).toHaveBeenCalledTimes(1);
  });

  it("still opens the page when the deleted check fails", async () => {
    const service = renderRoute({
      getArchivedState: vi.fn().mockRejectedValue(new Error("network down")),
      load: vi.fn().mockResolvedValue(loadedBlueprint),
    });

    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
    expect(pageMounts).toHaveBeenCalledTimes(1);
    expect(service.getArchivedState).toHaveBeenCalledTimes(1);
  });

  it("keeps the page unmounted while the blueprint service isn't ready yet", async () => {
    renderWithProviders(<BlueprintRoute />, {
      mockClient: createMockCogniteClient(),
      user: { email: "u@test.com", role: "editor" },
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    // The deleted check is idle without a service; the page used to mount for that moment.
    expect(pageMounts).not.toHaveBeenCalled();
    expect(screen.getByText("Loading blueprint…")).toBeInTheDocument();
  });

  it("opens the blueprint after it is restored from the notice", async () => {
    const getArchivedState = vi
      .fn()
      .mockResolvedValueOnce({ archived: true, blueprint: deletedBlueprint })
      .mockResolvedValue({ archived: false });
    const service = renderRoute({
      getArchivedState,
      load: vi.fn().mockResolvedValue(loadedBlueprint),
      restore: vi.fn().mockResolvedValue(undefined),
    });

    await userEvent.click(await screen.findByRole("button", { name: "Restore" }));

    await waitFor(() => expect(screen.getByTestId("page")).toHaveTextContent("loaded"));
    expect(pageMounts).toHaveBeenCalledTimes(1);
    expect(service.load).toHaveBeenCalledTimes(1);
  });
});
