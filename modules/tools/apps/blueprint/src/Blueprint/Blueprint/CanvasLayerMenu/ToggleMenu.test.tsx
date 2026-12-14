import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ToggleMenu } from "./ToggleMenu";
import { ALL_LAYERS_VISIBLE } from "./layers";

describe("ToggleMenu", () => {
  const onToggleLayer = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders one plain toggle per category, with no instruction header", () => {
    renderWithProviders(
      <ToggleMenu layerStatus={ALL_LAYERS_VISIBLE} onToggleLayer={onToggleLayer} />
    );
    expect(screen.queryByText("Click to turn on / off")).not.toBeInTheDocument();
    expect(screen.getByText("Annotations")).toBeInTheDocument();
    expect(screen.getByText("Time series")).toBeInTheDocument();
    expect(screen.getByText("Drawings")).toBeInTheDocument();
  });

  it.each([
    ["Annotations", "annotation"],
    ["Time series", "timeseries"],
    ["Drawings", "drawing"],
  ])("toggles %s on click", async (label, key) => {
    const user = userEvent.setup();
    renderWithProviders(
      <ToggleMenu layerStatus={ALL_LAYERS_VISIBLE} onToggleLayer={onToggleLayer} />
    );
    await user.click(screen.getByText(label));
    expect(onToggleLayer).toHaveBeenCalledWith(key);
  });

  it("puts the eye, the category icon and the label in one row", () => {
    const { container } = renderWithProviders(
      <ToggleMenu layerStatus={ALL_LAYERS_VISIBLE} onToggleLayer={onToggleLayer} />
    );
    const rows = container.querySelectorAll("[data-layer-row]");
    expect(rows).toHaveLength(3);
    for (const row of rows) {
      expect(row.className).toContain("flex-row");
      expect(row.children).toHaveLength(3);
      expect(row.lastElementChild?.textContent).toMatch(/Annotations|Time series|Drawings/);
    }
  });

  it("dims a hidden category", () => {
    renderWithProviders(
      <ToggleMenu
        layerStatus={{ ...ALL_LAYERS_VISIBLE, annotation: false }}
        onToggleLayer={onToggleLayer}
      />
    );
    const item = screen.getByText("Annotations").closest("[data-cogs-stub='Menu.Item']");
    expect(item).toHaveStyle({ filter: "grayscale(1)", opacity: 0.66 });
  });
});
