import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { PopulateDocumentsModal } from "./PopulateDocumentsModal";

const populateState = {
  linkedFiles: [] as Array<{
    id: number;
    externalId: string;
    name: string;
    description?: string;
    metadata?: Record<string, string>;
  }>,
  recentlyUpdatedFiles: [] as Array<{
    id: number;
    externalId: string;
    name: string;
  }>,
  recentlyAddedFiles: [] as Array<{
    id: number;
    externalId: string;
    name: string;
  }>,
  files: [] as Array<{
    id: number;
    externalId: string;
    name: string;
    description?: string;
    metadata?: Record<string, string>;
  }>,
  isLoadingLinked: false,
  isLoadingRecentlyUpdated: false,
  isLoadingRecentlyAdded: false,
  isLoading: false,
  selections: [] as Array<{ externalId: string; name: string; id: number }>,
  isSelected: vi.fn<(file: { externalId: string }) => boolean>(() => false),
  isOnCanvas: vi.fn<(file: { externalId: string }) => boolean>(() => false),
  toggleItem: vi.fn(),
  selectAll: vi.fn(),
  deselectAll: vi.fn(),
  resetSelections: vi.fn(),
};

// Consumed via direct hook import; stubbed to control document fetching and selection state.
vi.mock("@/Blueprint/hooks/usePopulateDocuments", () => ({
  usePopulateDocuments: () => populateState,
}));

const defaultProps = {
  isOpen: true,
  assetShapes: [{ assetExternalId: "asset-a" }],
  existingFileExternalIds: new Set<string>(),
  onClose: vi.fn(),
  onConfirm: vi.fn(),
};

describe("PopulateDocumentsModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    populateState.linkedFiles = [];
    populateState.recentlyUpdatedFiles = [];
    populateState.recentlyAddedFiles = [];
    populateState.files = [];
    populateState.isLoadingLinked = false;
    populateState.isLoadingRecentlyUpdated = false;
    populateState.isLoadingRecentlyAdded = false;
    populateState.isLoading = false;
    populateState.selections = [];
    populateState.isSelected.mockReturnValue(false);
    populateState.isOnCanvas.mockReturnValue(false);
  });

  it("shows search hint and default sections when query is empty", () => {
    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);
    expect(
      screen.getByText("Type in the search box to find documents in CDF.")
    ).toBeInTheDocument();
    expect(screen.getByText("Files linked to assets on current Blueprint")).toBeInTheDocument();
    expect(screen.getByText("Recently updated files")).toBeInTheDocument();
    expect(screen.getByText("Recently added files")).toBeInTheDocument();
    expect(screen.queryByText("Search results")).not.toBeInTheDocument();
  });

  it("renders file rows in default sections", () => {
    populateState.linkedFiles = [{ id: 1, externalId: "doc-linked", name: "Linked.pdf" }];
    populateState.recentlyUpdatedFiles = [
      { id: 2, externalId: "doc-updated", name: "Updated.pdf" },
    ];
    populateState.recentlyAddedFiles = [{ id: 3, externalId: "doc-added", name: "Added.pdf" }];

    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    expect(screen.getByText("Linked.pdf")).toBeInTheDocument();
    expect(screen.getByText("Updated.pdf")).toBeInTheDocument();
    expect(screen.getByText("Added.pdf")).toBeInTheDocument();
  });

  it("shows search results section when query is entered", async () => {
    populateState.files = [{ id: 1, externalId: "doc-1", name: "Manual.pdf" }];
    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    await userEvent.type(screen.getByPlaceholderText("Search documents…"), "manual");

    expect(screen.getByText("Search results")).toBeInTheDocument();
    expect(
      screen.queryByText("Files linked to assets on current Blueprint")
    ).not.toBeInTheDocument();
    expect(screen.queryByText("Recently updated files")).not.toBeInTheDocument();
    expect(screen.queryByText("Recently added files")).not.toBeInTheDocument();
    expect(screen.getByText("Manual.pdf")).toBeInTheDocument();
  });

  it("disables confirm when nothing is selected", () => {
    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);
    expect(screen.getByRole("button", { name: "Add to Blueprint" })).toBeDisabled();
  });

  it("calls onConfirm with selections", async () => {
    const onConfirm = vi.fn();
    populateState.selections = [{ id: 1, externalId: "doc-1", name: "Manual.pdf" }];
    renderWithProviders(<PopulateDocumentsModal {...defaultProps} onConfirm={onConfirm} />);
    await userEvent.click(screen.getByRole("button", { name: "Add 1 document" }));
    expect(onConfirm).toHaveBeenCalledWith(populateState.selections);
  });

  it("shows already on canvas for disabled rows in search results", async () => {
    populateState.files = [{ id: 1, externalId: "doc-1", name: "Manual.pdf" }];
    populateState.isOnCanvas.mockReturnValue(true);
    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);
    await userEvent.type(screen.getByPlaceholderText("Search documents…"), "manual");
    expect(screen.getByText("Already on blueprint")).toBeInTheDocument();
  });

  it("reflects shared selection across sections", () => {
    populateState.linkedFiles = [{ id: 1, externalId: "doc-1", name: "Shared.pdf" }];
    populateState.recentlyUpdatedFiles = [{ id: 1, externalId: "doc-1", name: "Shared.pdf" }];
    populateState.isSelected.mockReturnValue(true);

    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    const checkboxes = screen.getAllByRole("checkbox");
    expect(checkboxes.length).toBeGreaterThanOrEqual(2);
    checkboxes.forEach((checkbox) => {
      expect(checkbox).toBeChecked();
    });
  });

  it("only counts that section's selected files in the section header", () => {
    populateState.linkedFiles = [{ id: 1, externalId: "doc-linked", name: "Linked.pdf" }];
    populateState.recentlyUpdatedFiles = [
      { id: 2, externalId: "doc-updated", name: "Updated.pdf" },
    ];
    populateState.isSelected.mockImplementation(
      (file: { externalId: string }) => file.externalId === "doc-linked"
    );
    populateState.selections = [{ id: 1, externalId: "doc-linked", name: "Linked.pdf" }];

    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    const linkedSection = screen.getByTestId("populate-documents-linked-section");
    const updatedSection = screen.getByTestId("populate-documents-recently-updated-section");

    expect(within(linkedSection).getByText("1/1")).toBeInTheDocument();
    expect(within(updatedSection).getByText("0/1")).toBeInTheDocument();
  });

  it("supports select all via accessible button label excluding on-canvas files", async () => {
    const linked = [
      { id: 1, externalId: "doc-1", name: "Doc1.pdf" },
      { id: 2, externalId: "doc-2", name: "Doc2.pdf" },
    ];
    populateState.linkedFiles = linked;
    populateState.isOnCanvas.mockImplementation(
      (file: { externalId: string }) => file.externalId === "doc-2"
    );

    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    const selectAllBtn = screen.getByRole("button", {
      name: /select all files linked to assets on current blueprint/i,
    });
    expect(selectAllBtn).toBeInTheDocument();
    await userEvent.click(selectAllBtn);

    expect(populateState.selectAll).toHaveBeenCalledWith([
      { id: 1, externalId: "doc-1", name: "Doc1.pdf" },
    ]);
  });

  it("supports deselect all via accessible button label", async () => {
    const linked = [
      { id: 1, externalId: "doc-1", name: "Doc1.pdf" },
      { id: 2, externalId: "doc-2", name: "Doc2.pdf" },
    ];
    populateState.linkedFiles = linked;
    populateState.isSelected.mockReturnValue(true);

    renderWithProviders(<PopulateDocumentsModal {...defaultProps} />);

    const deselectAllBtn = screen.getByRole("button", {
      name: /deselect all files linked to assets on current blueprint/i,
    });
    expect(deselectAllBtn).toBeInTheDocument();
    await userEvent.click(deselectAllBtn);

    expect(populateState.deselectAll).toHaveBeenCalledWith(linked);
  });
});
