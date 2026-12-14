import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act, fireEvent } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Navigator } from "./Navigator";

// Child view component; stubbed to isolate Navigator tab switching without child dependencies.
vi.mock("./SearchNavigator", () => ({
  SearchNavigator: ({ searchString }: { searchString: string }) => (
    <div data-testid="search-navigator">Search: {searchString}</div>
  ),
}));

// Child view component; stubbed to isolate Navigator view switching without child dependencies.
vi.mock("./Selector", () => ({
  Selector: () => <div data-testid="selector-view">Selector</div>,
}));

const baseProps = {
  shapes: [],
  externalId: "bp-1",
  onAddFile: vi.fn(),
  onExistingFileClicked: vi.fn(),
  onExistingAssetClicked: vi.fn(),
  onShapeClicked: vi.fn(),
};

describe("Navigator", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("renders selector view when search is empty", () => {
    renderWithProviders(<Navigator {...baseProps} />);
    expect(screen.getByTestId("selector-view")).toBeInTheDocument();
    expect(screen.queryByTestId("search-navigator")).not.toBeInTheDocument();
  });

  it("switches to search navigator after debounced input", () => {
    renderWithProviders(<Navigator {...baseProps} />);

    fireEvent.change(screen.getByPlaceholderText("Search.."), { target: { value: "pump" } });
    act(() => {
      vi.advanceTimersByTime(100);
    });

    expect(screen.getByTestId("search-navigator")).toHaveTextContent("Search: pump");
    expect(screen.queryByTestId("selector-view")).not.toBeInTheDocument();
  });

  it("clears search string when clear button is clicked", () => {
    renderWithProviders(<Navigator {...baseProps} />);

    fireEvent.change(screen.getByPlaceholderText("Search.."), { target: { value: "valve" } });
    act(() => {
      vi.advanceTimersByTime(100);
    });
    expect(screen.getByTestId("search-navigator")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Clear search" }));
    act(() => {
      vi.advanceTimersByTime(100);
    });

    expect(screen.getByTestId("selector-view")).toBeInTheDocument();
    expect(screen.getByPlaceholderText("Search..")).toHaveValue("");
  });
});
