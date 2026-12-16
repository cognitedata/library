import type { RestoreConflict } from "@/Blueprint/utils/pending-save/draft-merge";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { RestoreConflictsModal } from "./RestoreConflictsModal";

const conflicts: RestoreConflict[] = [
  { key: "s:a", label: "Rectangle A", kind: "shape", local: { x: 1 }, server: { x: 2 } },
  { key: "s:b", label: "Text B", kind: "shape", local: undefined, server: { x: 2 } },
];

describe("RestoreConflictsModal", () => {
  const render = (onResolve = vi.fn(), items = conflicts) =>
    renderWithProviders(<RestoreConflictsModal conflicts={items} onResolve={onResolve} />, {
      mockClient: createMockCogniteClient(),
    });

  it("lists each clashing item with what happened to it", () => {
    render();
    expect(screen.getByText("Rectangle A")).toBeInTheDocument();
    expect(screen.getByText("You changed it, someone else changed it")).toBeInTheDocument();
    expect(screen.getByText("You deleted it, someone else changed it")).toBeInTheDocument();
  });

  it("keeps all of the user's versions by default", async () => {
    const onResolve = vi.fn();
    render(onResolve);
    await userEvent.click(screen.getByRole("button", { name: "Keep selected" }));
    expect([...onResolve.mock.calls[0][0]].sort()).toEqual(["s:a", "s:b"]);
  });

  it("loses a version when its box is unchecked", async () => {
    const onResolve = vi.fn();
    render(onResolve);
    await userEvent.click(screen.getAllByRole("checkbox")[0]);
    await userEvent.click(screen.getByRole("button", { name: "Keep selected" }));
    expect([...onResolve.mock.calls[0][0]]).toEqual(["s:b"]);
  });

  it("'Deselect all' then 'Keep selected' keeps nothing; 'Select all' restores everything", async () => {
    const onResolve = vi.fn();
    render(onResolve);
    await userEvent.click(screen.getByRole("button", { name: "Deselect all conflicts" }));
    await userEvent.click(screen.getByRole("button", { name: "Keep selected" }));
    expect(onResolve.mock.calls[0][0].size).toBe(0);
    await userEvent.click(screen.getByRole("button", { name: "Select all conflicts" }));
    await userEvent.click(screen.getByRole("button", { name: "Keep selected" }));
    expect([...onResolve.mock.calls[1][0]].sort()).toEqual(["s:a", "s:b"]);
  });

  it("shows how many of the user's versions are kept", async () => {
    render();
    expect(screen.getByText("2/2 kept")).toBeInTheDocument();
    await userEvent.click(screen.getAllByRole("checkbox")[0]);
    expect(screen.getByText("1/2 kept")).toBeInTheDocument();
  });

  it("is closed when there is nothing to decide", () => {
    render(vi.fn(), []);
    expect(screen.queryByText("Keep your unsaved changes?")).not.toBeInTheDocument();
  });
});
