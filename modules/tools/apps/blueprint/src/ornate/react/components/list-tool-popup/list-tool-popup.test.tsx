// Metrics library consumed via hook; stubbed to avoid telemetry dependencies during testing.
vi.mock("@cognite/metrics", () => ({
  useMetrics: () => ({ track: vi.fn() }),
}));

import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { describe, expect, it, vi } from "vitest";

import { ListToolPopup } from "./list-tool-popup";

describe("ListToolPopup", () => {
  it("renders noDataView when list is empty", () => {
    renderWithProviders(
      <ListToolPopup
        listItems={[]}
        listStatuses={[]}
        onItemChange={vi.fn()}
        client={createMockCogniteClient()}
        onStatusChange={vi.fn()}
        noDataView={<div>No list items</div>}
      />
    );
    expect(screen.getByText("No list items")).toBeInTheDocument();
  });

  it("skips asset retrieve when list has no asset ids", () => {
    const retrieve = vi.fn();
    const client = createMockCogniteClient();
    client.assets.retrieve = retrieve;

    renderWithProviders(
      <ListToolPopup
        listItems={[{ order: 1, text: "Task one" } as never]}
        listStatuses={[]}
        onItemChange={vi.fn()}
        client={client}
        onStatusChange={vi.fn()}
      />
    );

    expect(retrieve).not.toHaveBeenCalled();
  });
});
