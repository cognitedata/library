import type { RuleGroup } from "@/Blueprint/typings";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { Mock } from "vitest";
import { describe, expect, it, vi } from "vitest";

import { ruleLibraryKeys } from "@/pages/useRuleLibraryQueries";
import { GroupRow } from "./GroupRow";

const stubGroup = { id: "g1", name: "Alpha Group" };

const fullGroup: RuleGroup = {
  id: "g1",
  name: "Alpha Group",
  isGlobal: true,
  rules: [
    {
      id: "r1",
      name: "High value",
      type: "expression",
      expression: "value > 10",
      output: { fill: "#ef4444", text: "High" },
    },
  ],
};

function renderGroupRow(
  overrides: Partial<Parameters<typeof GroupRow>[0]> = {},
  options?: {
    fetchRules?: Mock<(id: string) => Promise<RuleGroup | null>>;
    loadRules?: Mock<(id: string) => Promise<RuleGroup | null>>;
    queryClient?: QueryClient;
    onEdit?: Mock<(group: RuleGroup) => void>;
    onDelete?: Mock<(id: string) => Promise<void>>;
  }
) {
  const fetchRules =
    options?.fetchRules ??
    vi.fn<(id: string) => Promise<RuleGroup | null>>().mockResolvedValue(fullGroup);
  const loadRules =
    options?.loadRules ??
    vi.fn<(id: string) => Promise<RuleGroup | null>>().mockResolvedValue(fullGroup);
  const queryClient =
    options?.queryClient ?? new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const onEdit = options?.onEdit ?? vi.fn<(group: RuleGroup) => void>();
  const onDelete =
    options?.onDelete ?? vi.fn<(id: string) => Promise<void>>().mockResolvedValue(undefined);

  render(
    <QueryClientProvider client={queryClient}>
      <GroupRow
        group={stubGroup}
        isSuperUser
        fetchRules={fetchRules}
        loadRules={loadRules}
        onEdit={onEdit}
        onDelete={onDelete}
        {...overrides}
      />
    </QueryClientProvider>
  );

  return { fetchRules, loadRules, onEdit, onDelete, queryClient };
}

describe("GroupRow", () => {
  it("shows the rule count and swatches without expanding", async () => {
    const { loadRules } = renderGroupRow();

    expect(await screen.findByText("1 rule")).toBeInTheDocument();
    expect(screen.getAllByTestId("group-swatch")).toHaveLength(1);
    expect(loadRules).toHaveBeenCalledWith("g1");
  });

  it("holds fixed slots for the count and swatches while loading", async () => {
    const never = vi.fn<(id: string) => Promise<RuleGroup | null>>(() => new Promise(() => {}));
    renderGroupRow({}, { loadRules: never });

    const swatchSlot = screen.getByTestId("group-swatch-slot");
    expect(swatchSlot).toHaveClass("min-w-36");
    expect(screen.getByTestId("group-count-slot")).toHaveClass("min-w-16");
    expect(screen.queryAllByTestId("group-swatch")).toHaveLength(0);
  });

  it("leaves the slots empty, without an error, when the read fails", async () => {
    const failing = vi
      .fn<(id: string) => Promise<RuleGroup | null>>()
      .mockRejectedValue(new Error("boom"));
    renderGroupRow({}, { loadRules: failing });

    await waitFor(() => expect(failing).toHaveBeenCalled());
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.queryAllByTestId("group-swatch")).toHaveLength(0);
    expect(screen.getByTestId("group-swatch-slot")).toBeInTheDocument();
  });

  it("follows a saved edit written into the group's cache entry", async () => {
    const { queryClient } = renderGroupRow();
    await screen.findByText("1 rule");

    queryClient.setQueryData(ruleLibraryKeys.groupFull("g1"), {
      ...fullGroup,
      rules: [
        ...fullGroup.rules,
        { id: "r2", type: "expression", expression: "value < 1", output: { fill: "#22c55e" } },
      ],
    });

    expect(await screen.findByText("2 rules")).toBeInTheDocument();
    expect(screen.getAllByTestId("group-swatch")).toHaveLength(2);
  });

  it("expands and shows rule conditions after fetch", async () => {
    const user = userEvent.setup();
    const { loadRules } = renderGroupRow();

    await user.click(screen.getByTitle("Expand conditions"));

    await waitFor(() => {
      expect(screen.getByText("value > 10")).toBeInTheDocument();
    });
    expect(loadRules).toHaveBeenCalledWith("g1");
  });

  it("calls onEdit with the fetched group when Edit is clicked", async () => {
    const user = userEvent.setup();
    const fetchRules = vi
      .fn<(id: string) => Promise<RuleGroup | null>>()
      .mockResolvedValue(fullGroup);
    const onEdit = vi.fn<(group: RuleGroup) => void>();
    renderGroupRow({}, { fetchRules, onEdit });

    await user.click(screen.getByRole("button", { name: "Edit" }));

    await waitFor(() => {
      expect(onEdit).toHaveBeenCalledWith(
        expect.objectContaining({
          id: "g1",
          name: "Alpha Group",
          rules: fullGroup.rules,
          isGlobal: true,
        })
      );
    });
  });

  it("shows delete confirmation and calls onDelete when confirmed", async () => {
    const user = userEvent.setup();
    const onDelete = vi.fn<(id: string) => Promise<void>>().mockResolvedValue(undefined);
    renderGroupRow({}, { onDelete });

    await user.click(screen.getByRole("button", { name: "Delete" }));
    expect(screen.getByText("Delete?")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Yes" }));

    await waitFor(() => {
      expect(onDelete).toHaveBeenCalledWith("g1");
    });
  });
});
