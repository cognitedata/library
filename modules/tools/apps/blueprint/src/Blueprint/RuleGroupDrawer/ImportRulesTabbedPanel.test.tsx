import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ComponentProps } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ImportRulesTabbedPanel } from "./ImportRulesTabbedPanel";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via a direct hook import; stubbed to spy on toast alerts without mounting ToastProvider.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

function renderPanel(overrides?: Partial<ComponentProps<typeof ImportRulesTabbedPanel>>) {
  const listGlobalGroups = vi.fn().mockResolvedValue([]);
  const listGlobalBundles = vi.fn().mockResolvedValue([]);
  const onImportGroup = vi.fn().mockResolvedValue(undefined);
  const onImportBundle = vi.fn().mockResolvedValue(undefined);
  const onClose = vi.fn();

  const props = {
    blueprintExternalId: "bp-test",
    linkedGroupIds: ["g-linked"],
    linkedBundleIds: ["b-linked"],
    listGlobalGroups,
    listGlobalBundles,
    onImportGroup,
    onImportBundle,
    onClose,
    ...overrides,
  };

  return {
    listGlobalGroups,
    listGlobalBundles,
    onImportGroup,
    onImportBundle,
    onClose,
    ...renderWithProviders(<ImportRulesTabbedPanel {...props} />, {
      mockClient: createMockCogniteClient({ project: "p" }),
    }),
  };
}

describe("ImportRulesTabbedPanel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders header, tabs, and close control", () => {
    renderPanel();
    expect(screen.getByRole("heading", { name: "Import Rules" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Bundles" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Groups" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Close" })).toBeInTheDocument();
  });

  it("calls onClose when Close is clicked", async () => {
    const user = userEvent.setup();
    const { onClose } = renderPanel();
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("lists library entries by name, then id, whatever order the server returns", async () => {
    const user = userEvent.setup();
    const listGlobalBundles = vi.fn().mockResolvedValue([
      { id: "b-2", name: "Zeta" },
      { id: "b-9", name: "alpha" },
      { id: "b-1", name: "Alpha" },
    ]);
    const listGlobalGroups = vi.fn().mockResolvedValue([
      { id: "g-2", name: "Group 10" },
      { id: "g-1", name: "Group 2" },
    ]);
    renderPanel({ listGlobalBundles, listGlobalGroups });

    await screen.findByText("Zeta");
    const order = () =>
      screen
        .getAllByRole("button", { name: "Import" })
        .map((button) => button.parentElement?.textContent?.replace("Import", ""));
    expect(order()).toEqual(["Alpha", "alpha", "Zeta"]);

    await user.click(screen.getByRole("button", { name: "Groups" }));
    await screen.findByText("Group 10");
    expect(order()).toEqual(["Group 2", "Group 10"]);
  });

  it("lists global bundles and imports on Import click", async () => {
    const user = userEvent.setup();
    const listGlobalBundles = vi
      .fn()
      .mockResolvedValue([{ id: "b-lib", name: "Shared bundle", ruleGroupIds: ["g-a", "g-b"] }]);
    const onImportBundle = vi.fn().mockResolvedValue(undefined);
    renderPanel({ listGlobalBundles, onImportBundle });

    await waitFor(() => {
      expect(screen.getByText("Shared bundle")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Import" }));
    expect(onImportBundle).toHaveBeenCalledWith("b-lib", ["g-a", "g-b"]);
    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith({
        title: 'Added "Shared bundle" to this blueprint',
        variant: "success",
        dedupeKey: "import-rules|b-lib",
      });
    });
  });

  it("switches to groups tab and imports a rule group", async () => {
    const user = userEvent.setup();
    const listGlobalGroups = vi
      .fn()
      .mockResolvedValue([{ id: "g-lib", name: "Shared group", tags: ["ts-1"] }]);
    const onImportGroup = vi.fn().mockResolvedValue(undefined);
    renderPanel({ listGlobalGroups, onImportGroup });

    await user.click(screen.getByRole("button", { name: "Groups" }));

    await waitFor(() => {
      expect(screen.getByText("Shared group")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Import" }));
    expect(onImportGroup).toHaveBeenCalledWith({ id: "g-lib", tags: ["ts-1"] });
    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith({
        title: 'Added "Shared group" to this blueprint',
        variant: "success",
        dedupeKey: "import-rules|g-lib",
      });
    });
  });

  it("filters rows by search text", async () => {
    const user = userEvent.setup();
    const listGlobalBundles = vi.fn().mockResolvedValue([
      { id: "b1", name: "Alpha bundle" },
      { id: "b2", name: "Beta bundle" },
    ]);
    renderPanel({ listGlobalBundles });

    await waitFor(() => {
      expect(screen.getByText("Alpha bundle")).toBeInTheDocument();
    });

    await user.type(screen.getByPlaceholderText("Filter by name…"), "beta");
    expect(screen.queryByText("Alpha bundle")).not.toBeInTheDocument();
    expect(screen.getByText("Beta bundle")).toBeInTheDocument();
  });

  it("shows loading state while bundles query is pending", () => {
    const listGlobalBundles = vi.fn(() => new Promise<never>(() => undefined)) as ComponentProps<
      typeof ImportRulesTabbedPanel
    >["listGlobalBundles"];
    renderPanel({ listGlobalBundles });
    expect(screen.getByText("Loading…")).toBeInTheDocument();
  });

  it("shows error message when bundle list fails", async () => {
    const listGlobalBundles = vi.fn().mockRejectedValue(new Error("network"));
    renderPanel({ listGlobalBundles });

    await waitFor(() => {
      expect(
        screen.getByText(/Could not load library\. Check your connection and permissions\./i)
      ).toBeInTheDocument();
    });
  });

  it("shows empty state when no bundles are available", async () => {
    renderPanel();
    await waitFor(() => {
      expect(screen.getByText(/No global bundles available to import/i)).toBeInTheDocument();
    });
  });

  it("shows groups empty state on groups tab", async () => {
    const user = userEvent.setup();
    renderPanel();
    await user.click(screen.getByRole("button", { name: "Groups" }));
    await waitFor(() => {
      expect(screen.getByText(/No global rule groups available to import/i)).toBeInTheDocument();
    });
  });

  it("keeps the list in place while importing: no new element before the first row", async () => {
    const user = userEvent.setup();
    let resolveImport!: () => void;
    const onImportBundle = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          resolveImport = resolve;
        })
    );
    const listGlobalBundles = vi.fn().mockResolvedValue([
      { id: "b-busy", name: "Busy bundle" },
      { id: "b-other", name: "Other bundle" },
    ]);
    renderPanel({ listGlobalBundles, onImportBundle });

    const firstName = await screen.findByText("Busy bundle");
    const listBox = firstName.closest("div[style*='overflow-y']") as HTMLElement;
    expect(listBox).toBeTruthy();
    const firstRow = listBox.firstElementChild;
    const childCountBefore = listBox.childElementCount;
    const statusLine = screen.getByTestId("import-status-line");

    const [busyButton, otherButton] = screen.getAllByRole("button", { name: "Import" });
    await user.click(busyButton);

    // The first element in the list box is still the first row; nothing was inserted.
    expect(listBox.firstElementChild).toBe(firstRow);
    expect(listBox.childElementCount).toBe(childCountBefore);
    expect(screen.queryByText(/Importing bundle/i)).not.toBeInTheDocument();
    // The status line stays mounted and empty (its space is reserved).
    expect(screen.getByTestId("import-status-line")).toBe(statusLine);
    expect(statusLine).toBeEmptyDOMElement();
    // Row-level state: own button is busy with its label unchanged (no width change), the
    // others are disabled.
    expect(busyButton).toHaveAttribute("aria-busy", "true");
    expect(busyButton).toHaveTextContent(/^Import$/);
    expect(busyButton).toHaveAttribute("data-busy-label", "Importing…");
    expect(otherButton).toBeDisabled();

    resolveImport();
    await waitFor(() => {
      expect(busyButton).not.toHaveAttribute("aria-busy");
    });
  });

  it("shows an import error in the reserved status line without touching the list", async () => {
    const user = userEvent.setup();
    const onImportBundle = vi.fn().mockRejectedValue(new Error("boom"));
    const listGlobalBundles = vi.fn().mockResolvedValue([{ id: "b1", name: "Fails bundle" }]);
    renderPanel({ listGlobalBundles, onImportBundle });

    const firstName = await screen.findByText("Fails bundle");
    const listBox = firstName.closest("div[style*='overflow-y']") as HTMLElement;
    const childCountBefore = listBox.childElementCount;

    await user.click(screen.getByRole("button", { name: "Import" }));

    await waitFor(() => {
      expect(screen.getByTestId("import-status-line")).toHaveTextContent(
        "Could not import bundle: boom"
      );
    });
    expect(listBox.childElementCount).toBe(childCountBefore);
    expect(screen.getByText("Fails bundle")).toBeInTheDocument();
    expect(showToast).not.toHaveBeenCalled();
  });
});
