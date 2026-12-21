import type { ReviewRow, ReviewSheet } from "@/Blueprint/updates/updates-review";
import type { BlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import { cn } from "@/utils/ui";
import { Button, Icon } from "@cognite/cogs.js";
import { IconRefresh } from "@tabler/icons-react";
import { useEffect, useRef } from "react";

import { UpdateBoxPopover } from "./UpdateBoxPopover";
import { KIND_LABELS, KIND_PILL_CLASSES, checkErrorText } from "./updateRowText";

export type BlueprintUpdatesTabProps = {
  updates: BlueprintUpdates;
  /** Scrolls this sheet into view; `nonce` makes asking twice for the same sheet scroll twice. */
  scrollTo?: { sheetId?: string; nonce: number };
  /** Called once the scroll request is done with (scrolled, or nothing to scroll to), so it isn't repeated. */
  onScrollHandled?: () => void;
};

const formatChecked = (time: number) =>
  new Date(time).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });

function RowItem({
  row,
  updates,
  selected,
  declinedSection,
  sheetView,
}: {
  row: ReviewRow;
  updates: BlueprintUpdates;
  selected: boolean;
  declinedSection: boolean;
  sheetView: "before" | "after";
}) {
  const ref = useRef<HTMLLIElement>(null);
  useEffect(() => {
    if (selected) ref.current?.scrollIntoView?.({ block: "nearest" });
  }, [selected]);

  const { kind, title, detail, blocked, dependsOn } = row.row;
  const following = dependsOn !== undefined;
  const disabled = Boolean(blocked);
  return (
    <li
      ref={ref}
      data-testid="update-row"
      data-row-id={row.id}
      aria-current={selected}
      className={cn(
        "flex flex-col gap-1.5 border-b border-gray-100 py-2 pr-3 hover:bg-gray-50",
        following ? "pl-7" : "pl-3",
        selected && "bg-blue-50 hover:bg-blue-50",
        disabled && "opacity-60"
      )}
      onMouseEnter={() => updates.hoverRow(row.id)}
      onMouseLeave={() => updates.hoverRow(undefined)}
    >
      <button
        type="button"
        className="flex w-full min-w-0 cursor-pointer items-start gap-2 border-0 bg-transparent p-0 text-left"
        onClick={() => updates.focusRow(row.id)}
      >
        <span
          className={cn(
            "mt-0.5 shrink-0 rounded px-1.5 py-0.5 text-[10px] font-semibold",
            KIND_PILL_CLASSES[kind]
          )}
        >
          {KIND_LABELS[kind]}
        </span>
        <div className="min-w-0 flex-1">
          <div className="truncate text-xs font-medium text-gray-900" title={title}>
            {title}
          </div>
          {detail ? (
            <div className="truncate text-[11px] text-gray-500" title={detail}>
              {detail}
            </div>
          ) : null}
        </div>
      </button>
      {blocked ? <p className="m-0 text-[11px] text-gray-500">{blocked}</p> : null}
      {following ? null : (
        <div className="flex items-center justify-end gap-1">
          {kind === "version" ? (
            <fieldset className="m-0 mr-auto flex items-center gap-0.5 border-0 p-0">
              <legend className="sr-only">Show sheet</legend>
              {(["before", "after"] as const).map((view) => (
                <Button
                  key={view}
                  type={sheetView === view ? "secondary" : "ghost"}
                  size="small"
                  aria-pressed={sheetView === view}
                  onClick={(event) => {
                    event.stopPropagation();
                    updates.setSheetView(row.sheetId, view);
                  }}
                >
                  {view === "before" ? "Before" : "After"}
                </Button>
              ))}
            </fieldset>
          ) : null}
          {declinedSection ? null : (
            <Button
              type="ghost"
              size="small"
              disabled={disabled}
              onClick={(event) => {
                event.stopPropagation();
                updates.decline([row.id]);
              }}
            >
              Decline
            </Button>
          )}
          <Button
            type="primary"
            size="small"
            disabled={disabled}
            onClick={(event) => {
              event.stopPropagation();
              void updates.accept([row.id]);
            }}
          >
            Accept
          </Button>
        </div>
      )}
    </li>
  );
}

function SheetBlock({
  sheet,
  rows,
  declinedSection,
  updates,
}: {
  sheet: ReviewSheet;
  rows: ReviewRow[];
  declinedSection: boolean;
  updates: BlueprintUpdates;
}) {
  const acceptable = rows.filter((row) => !row.row.blocked && row.row.dependsOn === undefined);
  const view = updates.sheetViews[sheet.id] ?? "before";
  return (
    <section data-testid="update-sheet" data-sheet-id={sheet.id} aria-label={sheet.label}>
      <div className="flex flex-col gap-1 bg-gray-50 px-3 py-1.5">
        <button
          type="button"
          className="w-full min-w-0 cursor-pointer border-0 bg-transparent p-0 text-left text-xs font-semibold text-gray-800 hover:underline"
          title={sheet.label}
          onClick={() => updates.focusSheet(sheet.id)}
        >
          <span className="block truncate">{sheet.label}</span>
        </button>
        {acceptable.length > 0 ? (
          <div className="flex items-center justify-end gap-1">
            {declinedSection ? null : (
              <Button
                type="ghost"
                size="small"
                aria-label={`Decline all on ${sheet.label}`}
                onClick={() => updates.declineSheet(sheet.id)}
              >
                Decline all
              </Button>
            )}
            <Button
              type="ghost"
              size="small"
              aria-label={`Accept all on ${sheet.label}`}
              onClick={() =>
                void (declinedSection
                  ? updates.accept(rows.map((row) => row.id))
                  : updates.acceptSheet(sheet.id))
              }
            >
              Accept all
            </Button>
          </div>
        ) : null}
      </div>
      {sheet.errors.map((message) => (
        <p key={message} className="m-0 px-3 py-1 text-xs text-red-600">
          {checkErrorText(message)}
        </p>
      ))}
      {declinedSection
        ? null
        : sheet.notes?.map((note) => (
            <p key={note} className="m-0 px-3 py-1 text-xs text-gray-700">
              {note}
            </p>
          ))}
      {rows.length > 0 ? (
        <ul className="m-0 list-none p-0">
          {rows.map((row) => (
            <RowItem
              key={row.id}
              row={row}
              updates={updates}
              declinedSection={declinedSection}
              selected={updates.selectedRowId === row.id}
              sheetView={view}
            />
          ))}
        </ul>
      ) : null}
    </section>
  );
}

/**
 * The sidebar's Updates tab: how the blueprint differs from CDF, as New changes nobody has
 * answered and Declined ones. Accepting a change applies it right away (one undo step); declining
 * only moves it to Declined.
 */
export function BlueprintUpdatesTab({
  updates,
  scrollTo,
  onScrollHandled,
}: BlueprintUpdatesTabProps) {
  const bodyRef = useRef<HTMLDivElement>(null);
  const { setTabOpen } = updates;
  useEffect(() => {
    setTabOpen(true);
    return () => setTabOpen(false);
  }, [setTabOpen]);

  // A request scrolls once, when the check it started is done and the sheet is listed; after
  // that, changes to the list (an accept, a decline) leave the scroll position alone.
  const hasRequest = scrollTo !== undefined;
  const sheetId = scrollTo?.sheetId;
  const nonce = scrollTo?.nonce;
  const { checking, sheets } = updates;
  useEffect(() => {
    if (!hasRequest || checking) return;
    if (sheetId !== undefined) {
      const target = Array.from(
        bodyRef.current?.querySelectorAll<HTMLElement>("[data-sheet-id]") ?? []
      ).find((element) => element.dataset.sheetId === sheetId);
      target?.scrollIntoView?.({ block: "start" });
    }
    onScrollHandled?.();
  }, [hasRequest, sheetId, nonce, checking, sheets, onScrollHandled]);

  const newSheets = updates.sheets.filter(
    (sheet) => sheet.newRows.length > 0 || sheet.errors.length > 0
  );
  const declinedSheets = updates.sheets.filter((sheet) => sheet.declinedRows.length > 0);
  const declinedCount = declinedSheets.reduce((n, sheet) => n + sheet.declinedRows.length, 0);
  // The same changes the tab's badge counts: the ones that can be accepted.
  const newTotal = newSheets.reduce(
    (n, sheet) => n + sheet.newRows.filter((row) => !row.row.blocked).length,
    0
  );
  const upToDate = updates.checked && newSheets.length === 0 && declinedSheets.length === 0;
  const popoverRow = updates.popover
    ? updates.sheets
        .flatMap((sheet) => [...sheet.newRows, ...sheet.declinedRows])
        .find((row) => row.id === updates.popover?.rowId)
    : undefined;

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex shrink-0 flex-col gap-1 border-b border-gray-100 px-3 py-2">
        <div
          data-testid="updates-status"
          className="flex min-w-0 items-center gap-1.5 whitespace-nowrap text-xs text-gray-500"
        >
          {updates.checking ? (
            <>
              <Icon type="Loader" className="shrink-0" />
              <span className="truncate">Checking for updates…</span>
            </>
          ) : (
            <span className="truncate">
              {updates.lastChecked !== undefined
                ? `Checked at ${formatChecked(updates.lastChecked)}`
                : "Not checked yet"}
            </span>
          )}
        </div>
        <div className="flex flex-wrap items-center justify-end gap-1">
          <Button
            type="ghost"
            size="small"
            disabled={updates.checking}
            onClick={() => void updates.refresh()}
          >
            <IconRefresh className="size-3.5" aria-hidden />
            Refresh
          </Button>
          {updates.newCount > 0 ? (
            <>
              <Button type="ghost" size="small" onClick={() => updates.declineAll()}>
                Decline all
              </Button>
              <Button type="primary" size="small" onClick={() => void updates.acceptAll()}>
                Accept all
              </Button>
            </>
          ) : null}
        </div>
      </div>
      <div ref={bodyRef} className="flex min-h-0 flex-1 flex-col overflow-y-auto overflow-x-hidden">
        {!updates.checked ? (
          <p className="m-0 px-3 py-4 text-xs text-gray-500">
            {updates.checking ? "Checking the sheets against CDF…" : "Refresh to check the sheets."}
          </p>
        ) : null}
        {upToDate ? (
          <p className="m-0 px-3 py-4 text-sm text-gray-700">Everything is up to date</p>
        ) : null}
        {newSheets.length > 0 ? (
          <div data-testid="updates-new">
            <h3 className="m-0 px-3 pb-1 pt-3 text-[11px] font-semibold uppercase tracking-wide text-gray-600">
              New ({newTotal})
            </h3>
            {newSheets.map((sheet) => (
              <SheetBlock
                key={sheet.id}
                sheet={sheet}
                rows={sheet.newRows}
                declinedSection={false}
                updates={updates}
              />
            ))}
          </div>
        ) : null}
        {declinedSheets.length > 0 ? (
          <div data-testid="updates-declined">
            <h3 className="m-0 px-3 pb-1 pt-3 text-[11px] font-semibold uppercase tracking-wide text-gray-600">
              Declined ({declinedCount})
            </h3>
            {declinedSheets.map((sheet) => (
              <SheetBlock
                key={sheet.id}
                sheet={{ ...sheet, errors: [], notes: undefined }}
                rows={sheet.declinedRows}
                declinedSection
                updates={updates}
              />
            ))}
          </div>
        ) : null}
      </div>
      {updates.popover && popoverRow ? (
        <UpdateBoxPopover
          row={popoverRow}
          x={updates.popover.x}
          y={updates.popover.y}
          onAccept={() => void updates.accept([popoverRow.id])}
          onDecline={() => updates.decline([popoverRow.id])}
          onClose={updates.closePopover}
        />
      ) : null}
    </div>
  );
}
