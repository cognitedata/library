import { BundleRow } from "@/pages/RuleLibrary/BundleRow";
import { makeRule, makeRuleGroup } from "@/test-utils/factories";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const defaultBundle = { id: "bundle-1", name: "Safety bundle", description: "Desc" };

function renderRow(
  overrides: Partial<Parameters<typeof BundleRow>[0]> = {},
  opts?: { isSuperUser?: boolean }
) {
  const fetchMembers = vi.fn().mockResolvedValue(["group-1"]);
  const fetchMemberGroups = vi.fn().mockResolvedValue([
    makeRuleGroup({
      id: "group-1",
      name: "Pressure rules",
      rules: [makeRule({ id: "r1", expression: "p > 1", output: { fill: "#ef4444" } })],
    }),
  ]);
  const onEdit = vi.fn();
  const onDelete = vi.fn().mockResolvedValue(undefined);

  renderWithProviders(
    <BundleRow
      bundle={defaultBundle}
      isSuperUser={opts?.isSuperUser ?? true}
      fetchMembers={fetchMembers}
      fetchMemberGroups={fetchMemberGroups}
      onEdit={onEdit}
      onDelete={onDelete}
      {...overrides}
    />
  );

  return { fetchMembers, fetchMemberGroups, onEdit, onDelete };
}

describe("BundleRow", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("hides edit/delete controls for non-superusers", () => {
    renderRow({}, { isSuperUser: false });
    expect(screen.queryByRole("button", { name: "Edit" })).not.toBeInTheDocument();
    expect(screen.queryByLabelText("Delete bundle")).not.toBeInTheDocument();
  });

  it("expands to load member groups and shows nested rules", async () => {
    const user = userEvent.setup();
    const { fetchMembers, fetchMemberGroups } = renderRow();

    await user.click(screen.getByTitle("Expand bundle"));
    expect(fetchMembers).toHaveBeenCalledWith("bundle-1");
    await waitFor(() => {
      expect(fetchMemberGroups).toHaveBeenCalledWith(["group-1"]);
    });
    expect(await screen.findByText("Pressure rules")).toBeInTheDocument();

    await user.click(screen.getByText("Pressure rules"));
    expect(screen.getByText(/1 rule/i)).toBeInTheDocument();
  });

  it("shows empty state when member fetch fails", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi.fn().mockRejectedValue(new Error("fetch failed"));
    const fetchMemberGroups = vi.fn();

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={fetchMemberGroups}
        onEdit={vi.fn()}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("No rule groups in this bundle.")).toBeInTheDocument();
  });

  it("confirms delete and calls onDelete", async () => {
    const user = userEvent.setup();
    const { onDelete } = renderRow();

    await user.click(screen.getByLabelText("Delete bundle"));
    expect(screen.getByText("Delete?")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Yes" }));

    await waitFor(() => {
      expect(onDelete).toHaveBeenCalledWith("bundle-1");
    });
  });

  it("loads members on edit when bundle has not been expanded", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi.fn().mockResolvedValue(["group-9"]);
    const onEdit = vi.fn();

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={vi.fn()}
        onEdit={onEdit}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByRole("button", { name: "Edit" }));
    await waitFor(() => {
      expect(onEdit).toHaveBeenCalledWith(
        expect.objectContaining({
          id: "bundle-1",
          ruleGroupIds: ["group-9"],
        })
      );
    });
  });

  it("does not open the editor when the edit-time member fetch fails", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi.fn().mockRejectedValue(new Error("boom"));
    const onEdit = vi.fn();

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={vi.fn()}
        onEdit={onEdit}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByRole("button", { name: "Edit" }));
    await waitFor(() => expect(fetchMembers).toHaveBeenCalledTimes(1));
    expect(onEdit).not.toHaveBeenCalled();
  });

  it("reads the members again on edit after an expand that failed", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi
      .fn()
      .mockRejectedValueOnce(new Error("boom"))
      .mockResolvedValueOnce(["group-3"]);
    const onEdit = vi.fn();

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={vi.fn()}
        onEdit={onEdit}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("No rule groups in this bundle.")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Edit" }));
    await waitFor(() => {
      expect(onEdit).toHaveBeenCalledWith(expect.objectContaining({ ruleGroupIds: ["group-3"] }));
    });
  });

  it("collapses expanded bundle and cancels delete confirmation", async () => {
    const user = userEvent.setup();
    renderRow();

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("Pressure rules")).toBeInTheDocument();

    await user.click(screen.getByTitle("Collapse"));
    expect(screen.queryByText("Pressure rules")).not.toBeInTheDocument();

    await user.click(screen.getByLabelText("Delete bundle"));
    expect(screen.getByText("Delete?")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "No" }));
    expect(screen.queryByText("Delete?")).not.toBeInTheDocument();
  });

  it("shows singular group count and reuses cached members on edit", async () => {
    const user = userEvent.setup();
    const { onEdit } = renderRow();

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("1 group")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Edit" }));
    await waitFor(() => {
      expect(onEdit).toHaveBeenCalledWith(expect.objectContaining({ ruleGroupIds: ["group-1"] }));
    });
  });

  it("edits with every listed member when one member group failed to load", async () => {
    const user = userEvent.setup();
    // group-2's own read failed, so only group-1 comes back as a loaded group.
    const fetchMembers = vi.fn().mockResolvedValue(["group-1", "group-2"]);
    const fetchMemberGroups = vi
      .fn()
      .mockResolvedValue([makeRuleGroup({ id: "group-1", name: "Pressure rules" })]);
    const { onEdit } = renderRow({ fetchMembers, fetchMemberGroups });

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("Pressure rules")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Edit" }));
    await waitFor(() => {
      expect(onEdit).toHaveBeenCalledWith(
        expect.objectContaining({ ruleGroupIds: ["group-1", "group-2"] })
      );
    });
    expect(fetchMembers).toHaveBeenCalledTimes(1);
  });

  it("renders nested rules without color chips when output has no fill", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi.fn().mockResolvedValue(["group-1"]);
    const fetchMemberGroups = vi.fn().mockResolvedValue([
      makeRuleGroup({
        id: "group-1",
        name: "No color rules",
        rules: [makeRule({ id: "r1", expression: "x > 1", output: {} })],
      }),
    ]);

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={fetchMemberGroups}
        onEdit={vi.fn()}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByTitle("Expand bundle"));
    await user.click(await screen.findByText("No color rules"));
    expect(screen.getByText(/1 rule/i)).toBeInTheDocument();
    await user.click(screen.getByText("No color rules"));
    expect(screen.queryByText("x > 1")).not.toBeInTheDocument();
  });

  it("shows loading state while member groups fetch", async () => {
    const user = userEvent.setup();
    let resolveMembers: (ids: string[]) => void;
    const fetchMembers = vi.fn(
      () =>
        new Promise<string[]>((resolve) => {
          resolveMembers = resolve;
        })
    );
    const fetchMemberGroups = vi.fn().mockResolvedValue([]);

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={fetchMemberGroups}
        onEdit={vi.fn()}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByTitle("Expand bundle"));
    expect(screen.getByText("Loading groups…")).toBeInTheDocument();
    resolveMembers!([]);
    expect(await screen.findByText("No rule groups in this bundle.")).toBeInTheDocument();
  });

  it("shows plural group count and color chips with stroke", async () => {
    const user = userEvent.setup();
    const fetchMembers = vi.fn().mockResolvedValue(["group-1", "group-2"]);
    const fetchMemberGroups = vi.fn().mockResolvedValue([
      makeRuleGroup({
        id: "group-1",
        name: "Color rules",
        rules: [
          makeRule({ id: "r1", expression: "a > 1", output: { fill: "#ef4444", stroke: "#111" } }),
          makeRule({ id: "r2", expression: "b > 2", output: { fill: "#22c55e" } }),
        ],
      }),
      makeRuleGroup({ id: "group-2", name: "Second group", rules: [] }),
    ]);

    renderWithProviders(
      <BundleRow
        bundle={defaultBundle}
        isSuperUser
        fetchMembers={fetchMembers}
        fetchMemberGroups={fetchMemberGroups}
        onEdit={vi.fn()}
        onDelete={vi.fn()}
      />
    );

    await user.click(screen.getByTitle("Expand bundle"));
    expect(await screen.findByText("2 groups")).toBeInTheDocument();
    await user.click(screen.getByText("Color rules"));
    expect(screen.getByText(/2 rules/i)).toBeInTheDocument();
  });
});
