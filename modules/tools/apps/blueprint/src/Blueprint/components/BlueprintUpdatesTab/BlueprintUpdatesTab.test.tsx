import { SHEET_CHECK_MESSAGES } from "@/Blueprint/updates/annotation-source";
import { updateRowId } from "@/Blueprint/updates/blueprint-updates";
import type { PendingSheetUpdate, UpdateRow } from "@/Blueprint/updates/types";
import type { ReviewRow, ReviewSheet } from "@/Blueprint/updates/updates-review";
import type { BlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";

import { BlueprintUpdatesTab } from "./BlueprintUpdatesTab";

const change = {
  sourceId: "annotations",
  sheetId: "a",
  groups: [],
  apply: vi.fn(),
} as PendingSheetUpdate;

const row = (
  sheetId: string,
  key: string,
  extra: Partial<UpdateRow> = {},
  declined = false
): ReviewRow => ({
  id: updateRowId(sheetId, "annotations:added", key),
  sheetId,
  groupId: "annotations:added",
  groupLabel: "Added",
  change,
  row: { key, title: `Title ${key}`, detail: `Detail ${key}`, kind: "added", ...extra },
  declined,
});

const sheet = (id: string, extra: Partial<ReviewSheet> = {}): ReviewSheet => ({
  id,
  label: `Sheet ${id}`,
  errors: [],
  newRows: [],
  declinedRows: [],
  hasAfterView: false,
  ...extra,
});

const makeUpdates = (extra: Partial<BlueprintUpdates> = {}): BlueprintUpdates => ({
  sheets: [],
  newCount: 0,
  checked: true,
  checking: false,
  lastChecked: new Date(2026, 11, 3, 15, 42).getTime(),
  selectedRowId: undefined,
  popover: undefined,
  sheetViews: {},
  accept: vi.fn().mockResolvedValue(undefined),
  decline: vi.fn(),
  acceptSheet: vi.fn().mockResolvedValue(undefined),
  declineSheet: vi.fn(),
  acceptAll: vi.fn().mockResolvedValue(undefined),
  declineAll: vi.fn(),
  refresh: vi.fn().mockResolvedValue(undefined),
  review: vi.fn(),
  setTabOpen: vi.fn(),
  hoverRow: vi.fn(),
  selectRow: vi.fn(),
  focusRow: vi.fn(),
  focusSheet: vi.fn(),
  setSheetView: vi.fn(),
  closePopover: vi.fn(),
  ...extra,
});

const render = (updates: BlueprintUpdates, scrollTo?: { sheetId?: string; nonce: number }) =>
  renderWithProviders(<BlueprintUpdatesTab updates={updates} scrollTo={scrollTo} />);

/** The sidebar's part: it keeps the request until the tab says it was handled. */
function WithRequest({
  updates,
  request,
}: {
  updates: BlueprintUpdates;
  request: { sheetId?: string; nonce: number };
}) {
  const [scrollTo, setScrollTo] = useState<typeof request | undefined>(request);
  return (
    <BlueprintUpdatesTab
      updates={updates}
      scrollTo={scrollTo}
      onScrollHandled={() => setScrollTo(undefined)}
    />
  );
}

describe("BlueprintUpdatesTab", () => {
  it("tells the sidebar it is showing, and that it is gone when it unmounts", () => {
    const updates = makeUpdates();
    const { unmount } = render(updates);
    expect(updates.setTabOpen).toHaveBeenLastCalledWith(true);

    unmount();

    expect(updates.setTabOpen).toHaveBeenLastCalledWith(false);
  });

  it("says everything is up to date, and when CDF was last checked", () => {
    render(makeUpdates());

    expect(screen.getByText("Everything is up to date")).toBeInTheDocument();
    expect(screen.getByText(/^Checked at /)).toBeInTheDocument();
    expect(screen.queryByText("New (0)")).not.toBeInTheDocument();
  });

  it("doesn't say it is up to date before the first check, or when a sheet couldn't be checked", () => {
    const { rerender } = render(
      makeUpdates({ checked: false, checking: true, lastChecked: undefined })
    );
    expect(screen.queryByText("Everything is up to date")).not.toBeInTheDocument();
    expect(screen.getByText("Checking for updates…")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Refresh/ })).toBeDisabled();

    rerender(
      <BlueprintUpdatesTab
        updates={makeUpdates({
          sheets: [sheet("a", { errors: [SHEET_CHECK_MESSAGES.unreadable] })],
        })}
      />
    );
    expect(screen.queryByText("Everything is up to date")).not.toBeInTheDocument();
    expect(
      screen.getByText("Couldn't check this sheet. Its document couldn't be opened.")
    ).toBeInTheDocument();
  });

  it("refreshes from the header", async () => {
    const updates = makeUpdates();
    render(updates);

    await userEvent.click(screen.getByRole("button", { name: /Refresh/ }));

    expect(updates.refresh).toHaveBeenCalledTimes(1);
  });

  it("lists New and Declined as separate sections, each with its sheets", () => {
    render(
      makeUpdates({
        newCount: 1,
        sheets: [
          sheet("a", {
            newRows: [row("a", "n1")],
            declinedRows: [row("a", "d1", {}, true), row("a", "d2", {}, true)],
          }),
          sheet("b", { declinedRows: [row("b", "d3", {}, true)] }),
        ],
      })
    );

    const news = screen.getByTestId("updates-new");
    expect(within(news).getByText("New (1)")).toBeInTheDocument();
    expect(within(news).getAllByTestId("update-row")).toHaveLength(1);
    const declined = screen.getByTestId("updates-declined");
    expect(within(declined).getByText("Declined (3)")).toBeInTheDocument();
    expect(within(declined).getAllByTestId("update-sheet")).toHaveLength(2);
    expect(within(declined).getAllByTestId("update-row")).toHaveLength(3);
  });

  it("accepts and declines a single change", async () => {
    const updates = makeUpdates({
      newCount: 1,
      sheets: [sheet("a", { newRows: [row("a", "n1")] })],
    });
    render(updates);
    const item = screen.getByTestId("update-row");
    const id = updateRowId("a", "annotations:added", "n1");

    await userEvent.click(within(item).getByRole("button", { name: "Accept" }));
    expect(updates.accept).toHaveBeenCalledWith([id]);
    await userEvent.click(within(item).getByRole("button", { name: "Decline" }));
    expect(updates.decline).toHaveBeenCalledWith([id]);
    expect(updates.focusRow).not.toHaveBeenCalled();
  });

  it("offers only Accept for a declined change", async () => {
    const updates = makeUpdates({
      sheets: [sheet("a", { declinedRows: [row("a", "d1", {}, true)] })],
    });
    render(updates);
    const item = screen.getByTestId("update-row");

    expect(within(item).queryByRole("button", { name: "Decline" })).not.toBeInTheDocument();
    await userEvent.click(within(item).getByRole("button", { name: "Accept" }));

    expect(updates.accept).toHaveBeenCalledWith([updateRowId("a", "annotations:added", "d1")]);
  });

  it("accepts and declines everything on a sheet, and everything in the tab", async () => {
    const updates = makeUpdates({
      newCount: 3,
      sheets: [
        sheet("a", { newRows: [row("a", "n1"), row("a", "n2")] }),
        sheet("b", { newRows: [row("b", "n3")] }),
      ],
    });
    render(updates);

    await userEvent.click(screen.getByRole("button", { name: "Accept all on Sheet a" }));
    await userEvent.click(screen.getByRole("button", { name: "Decline all on Sheet b" }));
    expect(updates.acceptSheet).toHaveBeenCalledWith("a");
    expect(updates.declineSheet).toHaveBeenCalledWith("b");

    await userEvent.click(screen.getByRole("button", { name: "Accept all" }));
    await userEvent.click(screen.getByRole("button", { name: "Decline all" }));
    expect(updates.acceptAll).toHaveBeenCalledTimes(1);
    expect(updates.declineAll).toHaveBeenCalledTimes(1);
  });

  it("has no tab-wide buttons when nothing is new", () => {
    render(makeUpdates({ sheets: [sheet("a", { declinedRows: [row("a", "d1", {}, true)] })] }));

    expect(screen.queryByRole("button", { name: "Accept all" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Decline all" })).not.toBeInTheDocument();
  });

  it("accepts all the declined changes of a sheet from Declined", async () => {
    const updates = makeUpdates({
      sheets: [sheet("a", { declinedRows: [row("a", "d1", {}, true), row("a", "d2", {}, true)] })],
    });
    render(updates);

    await userEvent.click(screen.getByRole("button", { name: "Accept all on Sheet a" }));

    expect(updates.accept).toHaveBeenCalledWith([
      updateRowId("a", "annotations:added", "d1"),
      updateRowId("a", "annotations:added", "d2"),
    ]);
    expect(
      screen.queryByRole("button", { name: "Decline all on Sheet a" })
    ).not.toBeInTheDocument();
  });

  it("greys out a locked change, with the reason, and can't accept it", () => {
    render(
      makeUpdates({
        sheets: [sheet("a", { newRows: [row("a", "n1", { blocked: LOCKED_REASON })] })],
      })
    );
    const item = screen.getByTestId("update-row");

    expect(within(item).getByText(LOCKED_REASON)).toBeInTheDocument();
    expect(within(item).getByRole("button", { name: "Accept" })).toBeDisabled();
    expect(within(item).getByRole("button", { name: "Decline" })).toBeDisabled();
    expect(item).toHaveClass("opacity-60");
    expect(screen.queryByRole("button", { name: /Accept all on/ })).not.toBeInTheDocument();
  });

  it("names each kind of change", () => {
    render(
      makeUpdates({
        sheets: [
          sheet("a", {
            newRows: [
              row("a", "1", { kind: "added" }),
              row("a", "2", { kind: "removed" }),
              row("a", "3", { kind: "assetChanged" }),
              row("a", "4", { kind: "moved" }),
              row("a", "5", { kind: "version" }),
            ],
          }),
        ],
      })
    );

    for (const label of ["Added", "Removed", "Asset changed", "Moved", "New document version"]) {
      expect(screen.getByText(label)).toBeInTheDocument();
    }
  });

  it("hovers, selects and moves the view from a change", async () => {
    const updates = makeUpdates({ sheets: [sheet("a", { newRows: [row("a", "n1")] })] });
    render(updates);
    const item = screen.getByTestId("update-row");
    const id = updateRowId("a", "annotations:added", "n1");

    await userEvent.hover(item);
    expect(updates.hoverRow).toHaveBeenCalledWith(id);
    await userEvent.unhover(item);
    expect(updates.hoverRow).toHaveBeenLastCalledWith(undefined);
    await userEvent.click(screen.getByText("Title n1"));
    expect(updates.focusRow).toHaveBeenCalledWith(id);
    await userEvent.click(screen.getByRole("button", { name: "Sheet a" }));
    expect(updates.focusSheet).toHaveBeenCalledWith("a");
  });

  it("marks the selected change", () => {
    render(
      makeUpdates({
        sheets: [sheet("a", { newRows: [row("a", "n1"), row("a", "n2")] })],
        selectedRowId: updateRowId("a", "annotations:added", "n2"),
      })
    );

    const [first, second] = screen.getAllByTestId("update-row");
    expect(first).toHaveAttribute("aria-current", "false");
    expect(second).toHaveAttribute("aria-current", "true");
  });

  it("toggles a sheet between Before and After on its new-version change", async () => {
    const updates = makeUpdates({
      sheets: [
        sheet("a", {
          hasAfterView: true,
          newRows: [row("a", "v2", { kind: "version" }), row("a", "n1", { dependsOn: "v2" })],
        }),
      ],
      sheetViews: { a: "after" },
    });
    render(updates);

    expect(screen.getByRole("button", { name: "After" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "Before" })).toHaveAttribute("aria-pressed", "false");
    await userEvent.click(screen.getByRole("button", { name: "Before" }));

    expect(updates.setSheetView).toHaveBeenCalledWith("a", "before");
    expect(updates.focusRow).not.toHaveBeenCalled();
  });

  it("gives the changes that follow a new version no buttons of their own", () => {
    render(
      makeUpdates({
        sheets: [
          sheet("a", {
            newRows: [row("a", "v2", { kind: "version" }), row("a", "n1", { dependsOn: "v2" })],
          }),
        ],
      })
    );

    const [version, following] = screen.getAllByTestId("update-row");
    expect(within(version).getByRole("button", { name: "Accept" })).toBeInTheDocument();
    expect(within(following).queryByRole("button", { name: "Accept" })).not.toBeInTheDocument();
    expect(within(following).queryByRole("button", { name: "Decline" })).not.toBeInTheDocument();
  });

  describe("header", () => {
    it("keeps 'Checking for updates…' with its loader on one line, above the buttons", () => {
      render(
        makeUpdates({
          checked: false,
          checking: true,
          lastChecked: undefined,
          newCount: 2,
          sheets: [sheet("a", { newRows: [row("a", "n1")] })],
        })
      );

      const status = screen.getByTestId("updates-status");
      expect(status).toHaveClass("whitespace-nowrap");
      expect(status).toHaveTextContent("Checking for updates…");
      expect(within(status).queryByRole("button")).not.toBeInTheDocument();
      // The buttons have their own row, so a narrow sidebar never squeezes the status.
      const refresh = screen.getByRole("button", { name: /Refresh/ });
      expect(status.parentElement).toContainElement(refresh);
      expect(refresh.parentElement).not.toBe(status.parentElement);
      expect(within(status).getByText("Checking for updates…")).toHaveClass("truncate");
    });

    it("keeps the last check's time on one line too", () => {
      render(makeUpdates());

      expect(screen.getByTestId("updates-status")).toHaveClass("whitespace-nowrap");
      expect(screen.getByText(/^Checked at /)).toHaveClass("truncate");
    });

    it("counts in New (N) the changes the badge counts: the ones that can be accepted", () => {
      render(
        makeUpdates({
          newCount: 1,
          sheets: [
            sheet("a", {
              newRows: [row("a", "n1"), row("a", "n2", { blocked: LOCKED_REASON })],
            }),
          ],
        })
      );

      expect(within(screen.getByTestId("updates-new")).getByText("New (1)")).toBeInTheDocument();
      expect(screen.getAllByTestId("update-row")).toHaveLength(2);
    });
  });

  describe("scroll request", () => {
    const withScroll = () => {
      const scrollIntoView = vi.fn();
      Element.prototype.scrollIntoView = scrollIntoView;
      const sheets = [
        sheet("a", { newRows: [row("a", "n1")] }),
        sheet("b", { newRows: [row("b", "n2")] }),
      ];
      return { scrollIntoView, sheets };
    };

    it("scrolls once: later changes to the list leave the position alone", () => {
      const { scrollIntoView, sheets } = withScroll();
      const request = { sheetId: "b", nonce: 1 };
      const { rerender } = renderWithProviders(
        <WithRequest updates={makeUpdates({ sheets })} request={request} />
      );
      expect(scrollIntoView).toHaveBeenCalledTimes(1);

      // An accept or a decline changes the list.
      rerender(
        <WithRequest
          updates={makeUpdates({ sheets: [sheets[1], sheet("c", { newRows: [row("c", "n3")] })] })}
          request={request}
        />
      );
      rerender(<WithRequest updates={makeUpdates({ sheets: [sheets[1]] })} request={request} />);

      expect(scrollIntoView).toHaveBeenCalledTimes(1);
    });

    it("waits for the check the request started, then scrolls to the sheet it lists", () => {
      const { scrollIntoView, sheets } = withScroll();
      const onScrollHandled = vi.fn();
      const request = { sheetId: "b", nonce: 1 };
      const { rerender } = renderWithProviders(
        <BlueprintUpdatesTab
          updates={makeUpdates({ checking: true, sheets: [sheets[0]] })}
          scrollTo={request}
          onScrollHandled={onScrollHandled}
        />
      );
      expect(scrollIntoView).not.toHaveBeenCalled();
      expect(onScrollHandled).not.toHaveBeenCalled();

      rerender(
        <BlueprintUpdatesTab
          updates={makeUpdates({ checking: false, sheets })}
          scrollTo={request}
          onScrollHandled={onScrollHandled}
        />
      );

      expect(scrollIntoView).toHaveBeenCalledTimes(1);
      expect(scrollIntoView.mock.contexts[0]).toHaveAttribute("data-sheet-id", "b");
      expect(onScrollHandled).toHaveBeenCalledTimes(1);
    });

    it("is handled even when the sheet has nothing to list, so it can't scroll later", () => {
      const { scrollIntoView, sheets } = withScroll();
      const onScrollHandled = vi.fn();

      renderWithProviders(
        <BlueprintUpdatesTab
          updates={makeUpdates({ sheets: [sheets[0]] })}
          scrollTo={{ sheetId: "up-to-date", nonce: 1 }}
          onScrollHandled={onScrollHandled}
        />
      );

      expect(scrollIntoView).not.toHaveBeenCalled();
      expect(onScrollHandled).toHaveBeenCalledTimes(1);
    });

    it("scrolls again for a new request for the same sheet", () => {
      const { scrollIntoView, sheets } = withScroll();
      const { rerender } = renderWithProviders(
        <BlueprintUpdatesTab
          updates={makeUpdates({ sheets })}
          scrollTo={{ sheetId: "b", nonce: 1 }}
        />
      );
      rerender(
        <BlueprintUpdatesTab
          updates={makeUpdates({ sheets })}
          scrollTo={{ sheetId: "b", nonce: 2 }}
        />
      );

      expect(scrollIntoView).toHaveBeenCalledTimes(2);
    });
  });

  it("scrolls to the sheet an entry point asked for", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const updates = makeUpdates({
      newCount: 2,
      sheets: [
        sheet("a", { newRows: [row("a", "n1")] }),
        sheet("b", { newRows: [row("b", "n2")] }),
      ],
    });

    render(updates, { sheetId: "b", nonce: 1 });

    expect(scrollIntoView).toHaveBeenCalledTimes(1);
    expect(scrollIntoView.mock.contexts[0]).toHaveAttribute("data-sheet-id", "b");
  });

  describe("popover on a clicked box", () => {
    const popover = (extra: Partial<UpdateRow> = {}, declined = false) => {
      const target = row("a", "n1", extra, declined);
      const updates = makeUpdates({
        sheets: [sheet("a", declined ? { declinedRows: [target] } : { newRows: [target] })],
        popover: { rowId: target.id, x: 40, y: 60 },
      });
      render(updates);
      return { updates, target };
    };

    it("accepts or declines the change of the box", async () => {
      const { updates, target } = popover();
      const box = screen.getByRole("region", { name: "Added: Title n1" });

      await userEvent.click(within(box).getByRole("button", { name: "Accept" }));
      await userEvent.click(within(box).getByRole("button", { name: "Decline" }));

      expect(updates.accept).toHaveBeenCalledWith([target.id]);
      expect(updates.decline).toHaveBeenCalledWith([target.id]);
    });

    it("closes with Escape or a click elsewhere", async () => {
      const { updates } = popover();

      await userEvent.keyboard("{Escape}");
      expect(updates.closePopover).toHaveBeenCalledTimes(1);
      await userEvent.click(document.body);
      expect(updates.closePopover).toHaveBeenCalledTimes(2);
    });

    it("explains a locked box, can't accept it and doesn't close when used", async () => {
      const { updates } = popover({ blocked: LOCKED_REASON });
      const box = screen.getByRole("region", { name: /^Added: / });

      expect(within(box).getByText(LOCKED_REASON)).toBeInTheDocument();
      expect(within(box).getByRole("button", { name: "Accept" })).toBeDisabled();
      await userEvent.click(within(box).getByText(LOCKED_REASON));
      expect(updates.closePopover).not.toHaveBeenCalled();
    });

    it("offers no Decline for a change that was declined already", () => {
      popover({}, true);

      const box = screen.getByRole("region", { name: /^Added: / });
      expect(within(box).queryByRole("button", { name: "Decline" })).not.toBeInTheDocument();
    });

    it("says a following change is applied with its new version", () => {
      popover({ dependsOn: "v2" });

      expect(
        screen.getByText("Applied together with the new document version.")
      ).toBeInTheDocument();
      expect(
        within(screen.getByRole("region", { name: /^Added: / })).getByRole("button", {
          name: "Accept",
        })
      ).toBeDisabled();
    });
  });
});
