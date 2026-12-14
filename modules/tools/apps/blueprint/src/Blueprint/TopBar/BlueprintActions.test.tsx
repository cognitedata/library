import { BlueprintActions } from "@/Blueprint/TopBar/BlueprintActions";
import type { BlueprintActionAvailability } from "@/Blueprint/utils/blueprint-actions";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

const all: BlueprintActionAvailability = {
  download: true,
  share: true,
  rename: true,
  duplicate: true,
  delete: true,
  restore: false,
  deletePermanently: false,
};

describe("BlueprintActions", () => {
  it("draws Download, Share, then the menu button", () => {
    renderWithProviders(<BlueprintActions availability={all} onAction={vi.fn()} />);
    const labels = screen.getAllByRole("button").map((b) => b.getAttribute("aria-label"));
    expect(labels).toEqual(["Download", "Share", "More actions"]);
  });

  it("lists Rename, Duplicate, a separator and a red Delete in the menu", async () => {
    renderWithProviders(<BlueprintActions availability={all} onAction={vi.fn()} />);
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((item) => item.textContent)).toEqual(["Rename", "Duplicate", "Delete"]);
    expect(screen.getByRole("separator")).toBeInTheDocument();
    expect(items[2].className).toContain("text-red-600");
  });

  it("reports the chosen action", async () => {
    const onAction = vi.fn();
    renderWithProviders(<BlueprintActions availability={all} onAction={onAction} />);
    await userEvent.click(screen.getByRole("button", { name: "Download" }));
    await userEvent.click(screen.getByRole("button", { name: "Share" }));
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));
    expect(onAction.mock.calls.map((call) => call[0])).toEqual(["download", "share", "duplicate"]);
  });

  it("has no Check for updates item (the Updates tab has Refresh)", async () => {
    renderWithProviders(<BlueprintActions availability={all} onAction={vi.fn()} />);
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await screen.findAllByRole("menuitem");
    expect(screen.queryByRole("menuitem", { name: "Check for updates" })).not.toBeInTheDocument();
  });

  it("hides the menu button when no menu item is allowed", () => {
    renderWithProviders(
      <BlueprintActions
        availability={{
          ...all,
          share: false,
          rename: false,
          duplicate: false,
          delete: false,
        }}
        onAction={vi.fn()}
      />
    );
    expect(screen.getByRole("button", { name: "Download" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
  });

  it("renders nothing when nothing is allowed", () => {
    const { container } = renderWithProviders(
      <BlueprintActions
        availability={{
          download: false,
          share: false,
          rename: false,
          duplicate: false,
          delete: false,
          restore: false,
          deletePermanently: false,
        }}
        onAction={vi.fn()}
      />
    );
    expect(container).toBeEmptyDOMElement();
  });
});
