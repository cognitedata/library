import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  BulkSelectHeader,
  BulkSelectToggle,
  bulkSelectAriaLabel,
  bulkSelectLabel,
} from "./BulkSelectHeader";

describe("bulkSelectLabel", () => {
  it("returns 'Select all' when not all selected and not filtered", () => {
    expect(bulkSelectLabel(false, false, 5)).toBe("Select all");
  });

  it("returns 'Deselect all' when all selected and not filtered", () => {
    expect(bulkSelectLabel(true, false, 5)).toBe("Deselect all");
  });

  it("returns 'Select N shown' when not all selected and filtered", () => {
    expect(bulkSelectLabel(false, true, 3)).toBe("Select 3 shown");
  });

  it("returns 'Deselect N shown' when all selected and filtered", () => {
    expect(bulkSelectLabel(true, true, 3)).toBe("Deselect 3 shown");
  });
});

describe("bulkSelectAriaLabel", () => {
  it("returns 'Select all {itemNoun}' when not all selected and not filtered", () => {
    expect(bulkSelectAriaLabel(false, false, 5, "linked time series")).toBe(
      "Select all linked time series"
    );
  });

  it("returns 'Deselect all {itemNoun}' when all selected and not filtered", () => {
    expect(bulkSelectAriaLabel(true, false, 5, "linked time series")).toBe(
      "Deselect all linked time series"
    );
  });

  it("returns 'Select N shown {itemNoun}' when not all selected and filtered", () => {
    expect(bulkSelectAriaLabel(false, true, 3, "linked time series")).toBe(
      "Select 3 shown linked time series"
    );
  });

  it("returns 'Deselect N shown {itemNoun}' when all selected and filtered", () => {
    expect(bulkSelectAriaLabel(true, true, 3, "linked time series")).toBe(
      "Deselect 3 shown linked time series"
    );
  });
});

describe("BulkSelectHeader", () => {
  it("renders count text as selectedCount/selectableCount without suffix", () => {
    renderWithProviders(
      <BulkSelectHeader
        selectedCount={1}
        selectableCount={4}
        allSelected={false}
        itemNoun="items"
        onSelectAll={vi.fn()}
        onDeselectAll={vi.fn()}
      />
    );
    expect(screen.getByText("1/4")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Select all items" })).toBeInTheDocument();
  });

  it("renders count text with countSuffix, e.g. '2/3 kept'", () => {
    renderWithProviders(
      <BulkSelectHeader
        selectedCount={2}
        selectableCount={3}
        countSuffix="kept"
        allSelected={false}
        itemNoun="items"
        onSelectAll={vi.fn()}
        onDeselectAll={vi.fn()}
      />
    );
    expect(screen.getByText("2/3 kept")).toBeInTheDocument();
  });

  it("calls onSelectAll when toggle is clicked and allSelected is false", async () => {
    const onSelectAll = vi.fn();
    const onDeselectAll = vi.fn();
    renderWithProviders(
      <BulkSelectHeader
        selectedCount={1}
        selectableCount={3}
        allSelected={false}
        itemNoun="items"
        onSelectAll={onSelectAll}
        onDeselectAll={onDeselectAll}
      />
    );
    await userEvent.click(screen.getByRole("button", { name: "Select all items" }));
    expect(onSelectAll).toHaveBeenCalledTimes(1);
    expect(onDeselectAll).not.toHaveBeenCalled();
  });

  it("calls onDeselectAll when toggle is clicked and allSelected is true", async () => {
    const onSelectAll = vi.fn();
    const onDeselectAll = vi.fn();
    renderWithProviders(
      <BulkSelectHeader
        selectedCount={3}
        selectableCount={3}
        allSelected={true}
        itemNoun="items"
        onSelectAll={onSelectAll}
        onDeselectAll={onDeselectAll}
      />
    );
    await userEvent.click(screen.getByRole("button", { name: "Deselect all items" }));
    expect(onDeselectAll).toHaveBeenCalledTimes(1);
    expect(onSelectAll).not.toHaveBeenCalled();
  });

  it("disables toggle button when selectableCount is 0", () => {
    renderWithProviders(
      <BulkSelectHeader
        selectedCount={0}
        selectableCount={0}
        allSelected={false}
        itemNoun="items"
        onSelectAll={vi.fn()}
        onDeselectAll={vi.fn()}
      />
    );
    expect(screen.getByRole("button", { name: "Select all items" })).toBeDisabled();
  });
});

describe("BulkSelectToggle", () => {
  it("stops click propagation when stopPropagation is true", async () => {
    const parentClick = vi.fn();
    const onSelectAll = vi.fn();
    document.addEventListener("click", parentClick);
    renderWithProviders(
      <BulkSelectToggle
        selectableCount={2}
        allSelected={false}
        itemNoun="items"
        onSelectAll={onSelectAll}
        onDeselectAll={vi.fn()}
        stopPropagation={true}
      />
    );
    await userEvent.click(screen.getByRole("button", { name: "Select all items" }));
    document.removeEventListener("click", parentClick);
    expect(onSelectAll).toHaveBeenCalledTimes(1);
    expect(parentClick).not.toHaveBeenCalled();
  });

  it("does not stop click propagation when stopPropagation is false", async () => {
    const parentClick = vi.fn();
    const onSelectAll = vi.fn();
    document.addEventListener("click", parentClick);
    renderWithProviders(
      <BulkSelectToggle
        selectableCount={2}
        allSelected={false}
        itemNoun="items"
        onSelectAll={onSelectAll}
        onDeselectAll={vi.fn()}
        stopPropagation={false}
      />
    );
    await userEvent.click(screen.getByRole("button", { name: "Select all items" }));
    document.removeEventListener("click", parentClick);
    expect(onSelectAll).toHaveBeenCalledTimes(1);
    expect(parentClick).toHaveBeenCalledTimes(1);
  });
});
