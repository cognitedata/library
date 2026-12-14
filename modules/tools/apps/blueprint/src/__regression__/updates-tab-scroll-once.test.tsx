/**
 * REGRESSION: the Updates tab scrolled back to the sheet an entry point asked for after every
 * accept or decline, because the sidebar kept the request for good and the tab scrolled again each
 * time its list changed.
 */
import { updateRowId } from "@/Blueprint/updates/blueprint-updates";
import type { PendingSheetUpdate } from "@/Blueprint/updates/types";
import type { ReviewSheet } from "@/Blueprint/updates/updates-review";
import type { BlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";

import { BlueprintUpdatesTab } from "@/Blueprint/components/BlueprintUpdatesTab/BlueprintUpdatesTab";

const change = {
  sourceId: "annotations",
  sheetId: "a",
  groups: [],
  apply: vi.fn(),
} as PendingSheetUpdate;

const sheet = (id: string, key: string): ReviewSheet => ({
  id,
  label: `Sheet ${id}`,
  errors: [],
  newRows: [
    {
      id: updateRowId(id, "annotations:added", key),
      sheetId: id,
      groupId: "annotations:added",
      groupLabel: "Added",
      change,
      row: { key, title: key, kind: "added" },
      declined: false,
    },
  ],
  declinedRows: [],
  hasAfterView: false,
});

const updates = (sheets: ReviewSheet[]): BlueprintUpdates => ({
  sheets,
  newCount: sheets.length,
  checked: true,
  checking: false,
  lastChecked: undefined,
  selectedRowId: undefined,
  popover: undefined,
  sheetViews: {},
  accept: vi.fn(),
  decline: vi.fn(),
  acceptSheet: vi.fn(),
  declineSheet: vi.fn(),
  acceptAll: vi.fn(),
  declineAll: vi.fn(),
  refresh: vi.fn(),
  review: vi.fn(),
  setTabOpen: vi.fn(),
  hoverRow: vi.fn(),
  selectRow: vi.fn(),
  focusRow: vi.fn(),
  focusSheet: vi.fn(),
  setSheetView: vi.fn(),
  closePopover: vi.fn(),
});

/** What the sidebar does with the request. */
function Sidebar({ model }: { model: BlueprintUpdates }) {
  const [request, setRequest] = useState<{ sheetId: string; nonce: number } | undefined>({
    sheetId: "b",
    nonce: 1,
  });
  return (
    <BlueprintUpdatesTab
      updates={model}
      scrollTo={request}
      onScrollHandled={() => setRequest(undefined)}
    />
  );
}

describe("Updates tab scroll request", () => {
  it("scrolls to the sheet once, not again when the list changes", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const { rerender } = renderWithProviders(
      <Sidebar model={updates([sheet("a", "1"), sheet("b", "2")])} />
    );
    expect(scrollIntoView).toHaveBeenCalledTimes(1);

    // The user accepts the change on sheet A.
    rerender(<Sidebar model={updates([sheet("b", "2")])} />);

    expect(scrollIntoView).toHaveBeenCalledTimes(1);
  });
});
