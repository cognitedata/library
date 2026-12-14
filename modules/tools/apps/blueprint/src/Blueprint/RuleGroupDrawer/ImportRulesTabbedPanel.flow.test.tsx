import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { QueryClient } from "@tanstack/react-query";
import { act, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { ImportRulesTabbedPanel } from "./ImportRulesTabbedPanel";

vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(), hideToast: vi.fn() }),
}));

const GROUPS = [
  { id: "g-a", name: "Alpha" },
  { id: "g-b", name: "Beta" },
  { id: "g-c", name: "Gamma" },
];

/** Links the group the moment Import is clicked (as the drawer does), settles it later. */
function Harness({
  settle,
  listGlobalGroups,
}: {
  settle: { resolve?: () => void; reject?: (e: Error) => void };
  listGlobalGroups: () => Promise<typeof GROUPS>;
}) {
  const [linked, setLinked] = useState<string[]>([]);
  return (
    <ImportRulesTabbedPanel
      blueprintExternalId="bp"
      linkedGroupIds={linked}
      linkedBundleIds={[]}
      listGlobalGroups={listGlobalGroups}
      listGlobalBundles={async () => []}
      onImportGroup={(stub) => {
        setLinked((l) => [...l, stub.id]);
        return new Promise<void>((resolve, reject) => {
          settle.resolve = resolve;
          settle.reject = (e) => {
            setLinked((l) => l.filter((id) => id !== stub.id));
            reject(e);
          };
        });
      }}
      onImportBundle={vi.fn()}
      onClose={vi.fn()}
    />
  );
}

const names = () =>
  screen
    .getAllByRole("button", { name: "Import" })
    .map((b) => b.parentElement?.textContent?.replace("Import", ""));

function setup(listGlobalGroups = vi.fn().mockResolvedValue(GROUPS)) {
  const settle: { resolve?: () => void; reject?: (e: Error) => void } = {};
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = renderWithProviders(
    <Harness settle={settle} listGlobalGroups={listGlobalGroups} />,
    {
      mockClient: createMockCogniteClient({ project: "p" }),
      queryClient,
    }
  );
  return { settle, queryClient, listGlobalGroups, ...view };
}

describe("ImportRulesTabbedPanel import flow", () => {
  it("keeps the clicked top row in place while busy, then lets it leave once", async () => {
    const user = userEvent.setup();
    const { settle, queryClient } = setup();
    await user.click(screen.getByRole("button", { name: "Groups" }));
    await screen.findByText("Alpha");
    // An older cache entry from before (another linked set) must not matter any more.
    queryClient.setQueryData(["rule-library", "groups", "bp", "g-x"], [{ id: "g-0", name: "Aaa" }]);

    const buttons = screen.getAllByRole("button", { name: "Import" });
    await user.click(buttons[0]);

    // Linked at once, yet still listed first, busy.
    expect(names()).toEqual(["Alpha", "Beta", "Gamma"]);
    expect(screen.getAllByRole("button", { name: "Import" })[0]).toHaveAttribute(
      "aria-busy",
      "true"
    );

    await act(async () => settle.resolve?.());
    await waitFor(() => expect(names()).toEqual(["Beta", "Gamma"]));

    // A later refetch of the full list never brings it back.
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: ["rule-library", "groups", "all"] });
    });
    expect(names()).toEqual(["Beta", "Gamma"]);
  });

  it("keeps a failed row in place with an error and lets it be tried again", async () => {
    const user = userEvent.setup();
    const { settle } = setup();
    await user.click(screen.getByRole("button", { name: "Groups" }));
    await screen.findByText("Alpha");
    await user.click(screen.getAllByRole("button", { name: "Import" })[0]);

    await act(async () => settle.reject?.(new Error("save failed")));

    await waitFor(() =>
      expect(screen.getByTestId("import-status-line")).toHaveTextContent("save failed")
    );
    expect(names()).toEqual(["Alpha", "Beta", "Gamma"]);
    expect(screen.getAllByRole("button", { name: "Import" })[0]).not.toHaveAttribute("aria-busy");
  });

  it("invalidates only the list queries after an import", async () => {
    const user = userEvent.setup();
    const { settle, queryClient } = setup();
    const spy = vi.spyOn(queryClient, "invalidateQueries");
    await user.click(screen.getByRole("button", { name: "Groups" }));
    await screen.findByText("Alpha");
    await user.click(screen.getAllByRole("button", { name: "Import" })[0]);
    await act(async () => settle.resolve?.());

    await waitFor(() => expect(spy).toHaveBeenCalled());
    for (const [filters] of spy.mock.calls) {
      expect(filters?.queryKey).not.toEqual(["rule-library"]);
      expect(filters?.exact).toBe(true);
    }
  });
});
